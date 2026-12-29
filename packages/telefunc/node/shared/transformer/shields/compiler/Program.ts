export { Program }
export type { Questions }

import fs from 'node:fs'
import path from 'node:path'
import { fileURLToPath } from 'node:url'
import { createFileSystemLayer } from 'typescript/fs'
import { SymbolFlags } from 'typescript/sync'
import type {
  API,
  APIRequestGenerator,
  Checker,
  FileNotifications,
  Program as Compiled,
  Snapshot,
  SyntheticProjectId,
  Type,
} from 'typescript/sync'
import { assert } from '../../../../../utils/assert.js'
import { isTelefuncFilePath } from '../../../../../utils/isTelefuncFilePath.js'
import { toPosixPath } from '../../../../../utils/path.js'
import { AppFiles } from './AppFiles.js'

/** Asks TypeScript with `yield*`. As each question is a round trip, `Program.askAll()` sends those of many together. */
type Questions<Answer> = APIRequestGenerator<Answer>

type ProgramOptions = { root: string; extensions: string[]; tsconfig: string | undefined }

type Loaded = { snapshot: Snapshot; compiled: Compiled<SyntheticProjectId>; files: AppFiles }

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
  private isStale = false
  private current: Loaded | undefined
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
    if (!this.current) {
      this.current = this.load()
      return
    }
    const { changed, deleted } = this.current.files.findChanges()
    if (!isNew && !this.isStale && changed.length === 0 && deleted.length === 0) return
    this.current = this.reload(this.current, { changed, deleted, invalidateAll: this.isStale })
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
    return this.getLoaded().compiled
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

  /** The app's files that may decide the types of `telefuncFile` */
  getDependencies(telefuncFile: string): string[] {
    return this.getLoaded().files.getDependencies(telefuncFile)
  }

  private getLoaded(): Loaded {
    assert(this.current)
    return this.current
  }

  private load(): Loaded {
    const { settings, fileSystem } = this.prepare()
    const snapshot = this.api.createSnapshot({ createPrograms: [settings], fileSystem })
    return this.toLoaded(snapshot, snapshot.operation.createdPrograms[0])
  }

  private reload(before: Loaded, fileNotifications: FileNotifications): Loaded {
    const { settings, fileSystem } = this.prepare()
    const { id } = before.compiled
    const reconfigurePrograms = [{ ...settings, id }]
    const snapshot = before.snapshot.update({ reconfigurePrograms, fileNotifications, fileSystem })
    const compiled = snapshot.getProgram(id)
    assert(compiled)
    before.snapshot.dispose()
    return this.toLoaded(snapshot, compiled)
  }

  private toLoaded(snapshot: Snapshot, compiled: Loaded['compiled']): Loaded {
    return { snapshot, compiled, files: new AppFiles(compiled, this.options.tsconfig) }
  }

  /** The program: the user's files, all telefunc files, and a file of ours that only exists for TypeScript */
  private prepare() {
    const { fileNames, options } = this.readConfig()
    for (const file of fileNames) if (isTypeScriptTelefuncFile(file)) this.telefuncFiles.add(file)
    const rootFiles = new Set([...fileNames, ...this.telefuncFiles, this.helperFile])
    return {
      settings: { rootFiles: [...rootFiles], compilerOptions: { ...options, ...FORCED_OPTIONS } },
      fileSystem: createFileSystemLayer([[this.helperFile, this.writeHelper()]]),
    }
  }

  private readConfig() {
    const { tsconfig, root } = this.options
    if (tsconfig) return this.api.parseConfigFile(tsconfig)
    const config = { compilerOptions: OPTIONS_WITHOUT_TSCONFIG, files: [] }
    return this.api.parseJsonConfigFileContent(config, { configDirectory: root })
  }

  private writeHelper(): string {
    const helperTypes = JSON.stringify(getHelperTypesPath())
    return [
      // The packages declare their types globally
      ...this.options.extensions.map((specifier) => `import ${JSON.stringify(specifier)}`),
      `import type { Inside } from ${helperTypes}`,
      `export type { NamedTypes, ShieldsMarker, Shield } from ${helperTypes}`,
      ...[...this.telefuncFiles].map(
        (file, i) => `export type File${i} = Inside<typeof import(${JSON.stringify(file)})>`,
      ),
    ].join('\n')
  }
}

function isTypeScriptTelefuncFile(file: string): boolean {
  return isTelefuncFilePath(file) && !/\.[cm]?jsx?$/.test(file)
}

/** A declaration file once it's built */
function getHelperTypesPath(): string {
  const directory = toPosixPath(path.dirname(fileURLToPath(import.meta.url)))
  const [built, source] = [`${directory}/helperTypes.d.ts`, `${directory}/helperTypes.ts`]
  if (fs.existsSync(built)) return built
  return source
}
