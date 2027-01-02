export { ProgramLoader }
export type { Program }

import fs from 'node:fs'
import path from 'node:path'
import { fileURLToPath } from 'node:url'
import { createFileSystemLayer } from 'typescript/fs'
import type { API, Checker, Program as Compiled, Snapshot, SyntheticProjectId } from 'typescript/async'
import { assert } from '../../../../../utils/assert.js'
import { toPosixPath } from '../../../../../utils/path.js'
import { addTimes, AppFiles, type Changes, type Times } from './AppFiles.js'
import { Declarations } from './Declarations.js'
import { NamedTypes } from './NamedTypes.js'
import { readTsConfig } from './TsConfigs.js'

type ProgramOptions = { root: string; extensions: string[]; tsconfig: string | undefined }

type Program = {
  checker: Checker
  snapshot: Snapshot
  compiled: Compiled<SyntheticProjectId>
  files: AppFiles
  declarations: Declarations
  namedTypes: NamedTypes
  hasAddons: boolean
  isStale: boolean
}

/** An explicit `strictNullChecks: false` overrides `strict` and makes TypeScript read `string | null` as `string`. */
const FORCED_OPTIONS = {
  strict: true,
  strictNullChecks: true,
  exactOptionalPropertyTypes: false,
  skipLibCheck: true,
  noEmit: true,
}

/** The user's TypeScript program for one tsconfig, as its files are on disk */
class ProgramLoader {
  /** Before TypeScript read any file */
  private readonly startedAt = Date.now()
  private readonly telefuncFiles = new Set<string>()
  private current: Program | undefined
  private readonly extensionsFile: string

  constructor(
    private readonly api: API,
    private readonly options: ProgramOptions,
  ) {
    this.extensionsFile = path.posix.join(options.root, '__telefunc_extensions.ts')
  }

  /** Reads `telefuncFile` if it's new, and what changed on disk since the last time. */
  async refresh(telefuncFile: string, canChange: boolean): Promise<Program> {
    const { current } = this
    let changes: Changes = { changed: [], deleted: [], times: new Map() }
    if (current && canChange) changes = current.files.findChanges()
    const { tsconfig } = this.options
    // The app may have left some out.
    if (tsconfig && changes.changed.includes(tsconfig)) this.telefuncFiles.clear()
    this.telefuncFiles.add(telefuncFile)
    if (!current) {
      this.current = await this.load(changes.times)
      return this.current
    }
    const unchanged = changes.changed.length === 0 && changes.deleted.length === 0
    if (unchanged && !current.isStale && current.files.has(telefuncFile)) return current
    this.current = await this.reload(current, changes)
    return this.current
  }

  private async load(times: Times): Promise<Program> {
    const { settings, fileSystem } = await this.prepare(times)
    const snapshot = await this.api.createSnapshot({ createPrograms: [settings], fileSystem })
    return this.toProgram(snapshot, snapshot.operation.createdPrograms[0], times)
  }

  private async reload(before: Program, { changed, deleted, times }: Changes): Promise<Program> {
    const { settings, fileSystem } = await this.prepare(times)
    const { id } = before.compiled
    const reconfigurePrograms = [{ ...settings, id }]
    const snapshot = await before.snapshot.update({
      reconfigurePrograms,
      fileNotifications: { changed, deleted },
      fileSystem,
    })
    const compiled = snapshot.getProgram(id)
    assert(compiled)
    await before.snapshot.dispose()
    return this.toProgram(snapshot, compiled, times)
  }

  private async toProgram(snapshot: Snapshot, compiled: Program['compiled'], times: Times): Promise<Program> {
    const { checker } = compiled.getProject()
    const [names, namedTypes] = await Promise.all([
      compiled.getSourceFileNames(),
      NamedTypes.load(checker, getHelperTypesPath()),
    ])
    const files = new AppFiles(compiled, names, times, this.startedAt, this.options.tsconfig)
    const declarations = new Declarations(compiled)
    // The symbol for receiving checks is exported only by telefunc/__internal.
    const hasAddons = names.some((file) => {
      return file.endsWith('/__internal.d.ts') || file.endsWith('/__internal.ts')
    })
    return { snapshot, compiled, checker, files, declarations, namedTypes, hasAddons, isStale: false }
  }

  /** The program: the user's files, all telefunc files, our own types, and those of the installed packages. `times` gets
   *  the files' times before TypeScript reads them. */
  private async prepare(times: Times) {
    const { tsconfig, root } = this.options
    if (tsconfig) addTimes(times, [tsconfig])
    const { fileNames, options } = await readTsConfig(tsconfig, root, this.api)
    const rootFiles = new Set([...fileNames, ...this.telefuncFiles, getHelperTypesPath(), this.extensionsFile])
    addTimes(times, rootFiles)
    return {
      settings: { rootFiles: [...rootFiles], compilerOptions: { ...options, ...FORCED_OPTIONS } },
      fileSystem: createFileSystemLayer([[this.extensionsFile, this.importExtensions()]]),
    }
  }

  /** The packages declare their types globally. */
  private importExtensions(): string {
    return this.options.extensions.map((specifier) => `import ${JSON.stringify(specifier)}`).join('\n')
  }
}

/** A declaration file once it's built */
function getHelperTypesPath(): string {
  const directory = toPosixPath(path.dirname(fileURLToPath(import.meta.url)))
  const built = `${directory}/helperTypes.d.ts`
  if (fs.existsSync(built)) return built
  return `${directory}/helperTypes.ts`
}
