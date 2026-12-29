export { Program }
export type { Questions }

import fs from 'node:fs'
import path from 'node:path'
import { fileURLToPath } from 'node:url'
import { isStringLiteral } from 'typescript/ast/is'
import { createFileSystemLayer } from 'typescript/fs'
import { SymbolFlags } from 'typescript/sync'
import type {
  API,
  APIRequestGenerator,
  Checker,
  CreateSnapshotProgramParams,
  FileNotifications,
  Program as Compiled,
  Snapshot,
  SyntheticProjectId,
  Type,
} from 'typescript/sync'
import { assert } from '../../../../../utils/assert.js'
import { getOrCreate } from '../../../../../utils/getOrCreate.js'
import { isTelefuncFilePath } from '../../../../../utils/isTelefuncFilePath.js'

/** Asks TypeScript with `yield*`. As each question is a round trip, `Program.askAll()` sends those of many together. */
type Questions<Answer> = APIRequestGenerator<Answer>

type ProgramOptions = { root: string; extensions: string[]; tsconfig: string | undefined }

const OPTIONS_WITHOUT_TSCONFIG = {
  target: 'esnext',
  module: 'esnext',
  moduleResolution: 'bundler',
  lib: ['esnext', 'dom', 'dom.iterable'],
}
/** Without `strict`, TypeScript reads `string | null` as `string`. */
const FORCED_OPTIONS = { strict: true, skipLibCheck: true, noEmit: true, exactOptionalPropertyTypes: false }

/** The user's TypeScript program for one tsconfig, as its files are on disk. */
class Program {
  private readonly telefuncFiles = new Set<string>()
  /** When each of the app's own files was last changed */
  private modified = new Map<string, number>()
  /** Which of them each file imports */
  private readonly imports = new Map<string, string[]>()
  private isStale = false
  private current: { snapshot: Snapshot; compiled: Compiled<SyntheticProjectId> } | undefined
  private readonly helperFile: string

  constructor(
    private readonly api: API,
    private readonly options: ProgramOptions,
  ) {
    this.helperFile = path.posix.join(options.root, '__telefunc_shields.ts')
  }

  /** Reads what changed on disk since the last time. */
  refresh(telefuncFile: string): void {
    const isNew = !this.telefuncFiles.has(telefuncFile)
    this.telefuncFiles.add(telefuncFile)
    const { changed, deleted } = this.findChanges()
    if (!isNew && !this.isStale && changed.length === 0 && deleted.length === 0) return
    this.load({ changed, deleted, invalidateAll: this.isStale })
    this.isStale = false
  }

  includes(telefuncFile: string): boolean {
    return this.telefuncFiles.has(telefuncFile)
  }

  /** The next `refresh()` reads everything again: a file that was missing leaves no trace. */
  invalidate(): void {
    this.isStale = true
  }

  get checker(): Checker {
    return this.compiled.getProject().checker
  }

  get compiled(): Compiled {
    assert(this.current)
    return this.current.compiled
  }

  askAll<Answer>(questions: Questions<Answer>[]): Answer[] {
    return this.api.batch(...questions)
  }

  getHelperType(name: string): Type {
    const { checker } = this
    const symbol = checker.getSymbolOfSourceFile(this.helperFile)
    assert(symbol)
    let exported = checker.getExportsOfModule(symbol).find((exported) => exported.name === name)
    assert(exported)
    if (exported.flags & SymbolFlags.Alias) exported = checker.getAliasedSymbol(exported)
    return checker.getDeclaredTypeOfSymbol(exported)
  }

  /** The `Inside` of a telefunc file: see helperTypes.ts */
  getInside(telefuncFile: string): Type {
    return this.getHelperType(`File${[...this.telefuncFiles].indexOf(telefuncFile)}`)
  }

  /** The app's files that may decide the types of `telefuncFile`: what it imports, and what's declared globally */
  getDependencies(telefuncFile: string): string[] {
    const { tsconfig } = this.options
    const global = [...this.modified.keys()].filter((file) => file === tsconfig || file.endsWith('.d.ts'))
    const found = new Set([telefuncFile, ...global])
    // This loop also goes over the files that it adds
    for (const file of found) {
      for (const imported of getOrCreate(this.imports, file, () => this.readImports(file))) found.add(imported)
    }
    found.delete(telefuncFile)
    return [...found]
  }

  private readImports(file: string): string[] {
    const { compiled } = this
    const specifiers = compiled.getSourceFile(file)?.imports ?? []
    const imports: string[] = []
    for (const specifier of specifiers) {
      if (!isStringLiteral(specifier)) continue
      const resolved = compiled.getResolvedModuleFromModuleSpecifier(specifier, file)?.resolvedFileName
      if (resolved !== undefined && this.modified.has(resolved)) imports.push(resolved)
    }
    return imports
  }

  private findChanges(): { changed: string[]; deleted: string[] } {
    const changed: string[] = []
    const deleted: string[] = []
    for (const [file, before] of this.modified) {
      const now = getModified(file)
      if (now === undefined) deleted.push(file)
      else if (now !== before) changed.push(file)
    }
    return { changed, deleted }
  }

  private load(fileNotifications: FileNotifications): void {
    const settings = this.readSettings()
    const fileSystem = createFileSystemLayer([[this.helperFile, this.writeHelper()]])
    const before = this.current
    if (before) {
      const reconfigurePrograms = [{ ...settings, id: before.compiled.id }]
      const snapshot = before.snapshot.update({ reconfigurePrograms, fileNotifications, fileSystem })
      const compiled = snapshot.getProgram(before.compiled.id)
      assert(compiled)
      this.current = { snapshot, compiled }
      before.snapshot.dispose()
    } else {
      const snapshot = this.api.createSnapshot({ createPrograms: [settings], fileSystem })
      this.current = { snapshot, compiled: snapshot.operation.createdPrograms[0] }
    }
    this.readModified()
  }

  private readModified(): void {
    const files = this.compiled.getSourceFileNames()
    const own: string[] = files.filter((file) => !file.includes('/node_modules/') && file !== this.helperFile)
    const { tsconfig } = this.options
    if (tsconfig) own.push(tsconfig)
    this.imports.clear()
    this.modified = new Map(own.map((file) => [file, getModified(file) ?? 0]))
  }

  private readSettings(): CreateSnapshotProgramParams {
    const { fileNames, options } = this.readConfig()
    for (const file of fileNames) if (isTypeScriptTelefuncFile(file)) this.telefuncFiles.add(file)
    const rootFiles = new Set([...fileNames, ...this.telefuncFiles, this.helperFile])
    return { rootFiles: [...rootFiles], compilerOptions: { ...options, ...FORCED_OPTIONS } }
  }

  private readConfig() {
    const { tsconfig, root } = this.options
    if (tsconfig) return this.api.parseConfigFile(tsconfig)
    const config = { compilerOptions: OPTIONS_WITHOUT_TSCONFIG, files: [] }
    return this.api.parseJsonConfigFileContent(config, { configDirectory: root })
  }

  private writeHelper(): string {
    const helperTypes = getHelperTypesPath()
    return [
      // The packages declare their types globally
      ...this.options.extensions.map((specifier) => `import '${specifier}'`),
      `import type { Inside } from '${helperTypes}'`,
      `export type { NamedTypes, ShieldsMarker, Shield } from '${helperTypes}'`,
      ...[...this.telefuncFiles].map((file, i) => `export type File${i} = Inside<typeof import('${file}')>`),
    ].join('\n')
  }
}

function isTypeScriptTelefuncFile(file: string): boolean {
  return isTelefuncFilePath(file) && !/\.[cm]?jsx?$/.test(file)
}

function getModified(file: string): number | undefined {
  return fs.statSync(file, { throwIfNoEntry: false })?.mtimeMs
}

/** A declaration file once it's built */
function getHelperTypesPath(): string {
  const directory = path.dirname(fileURLToPath(import.meta.url))
  const [built, source] = [`${directory}/helperTypes.d.ts`, `${directory}/helperTypes.ts`]
  if (fs.existsSync(built)) return built
  return source
}
