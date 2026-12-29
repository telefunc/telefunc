export { Program }

import fs from 'node:fs'
import path from 'node:path'
import { fileURLToPath } from 'node:url'
import { createFileSystemLayer } from 'typescript/fs'
import type { API, Checker, Program as Compiled, Snapshot, SyntheticProjectId } from 'typescript/async'
import { assert } from '../../../../../utils/assert.js'
import { isTelefuncFilePath } from '../../../../../utils/isTelefuncFilePath.js'
import { isTypeScriptFile } from '../../../../../utils/isTypeScriptFile.js'
import { toPosixPath } from '../../../../../utils/path.js'
import { addTimes, AppFiles, type Changes, type Times } from './AppFiles.js'
import { Declarations } from './Declarations.js'
import { NamedTypes } from './NamedTypes.js'

type ProgramOptions = { root: string; extensions: string[]; tsconfig: string | undefined }

type Loaded = {
  snapshot: Snapshot
  compiled: Compiled<SyntheticProjectId>
  files: AppFiles
  declarations: Declarations
  namedTypes: NamedTypes
}

const OPTIONS_WITHOUT_TSCONFIG = {
  target: 'esnext',
  module: 'esnext',
  moduleResolution: 'bundler',
  lib: ['esnext', 'dom', 'dom.iterable'],
}
/** Without `strict`, TypeScript reads `string | null` as `string`. */
const FORCED_OPTIONS = { strict: true, skipLibCheck: true, noEmit: true, exactOptionalPropertyTypes: false }

/** The user's TypeScript program for one tsconfig, as its files are on disk. Packages are read once, as Node does. */
class Program {
  private readonly telefuncFiles = new Set<string>()
  private isStale = false
  private current: Loaded | undefined
  private readonly extensionsFile: string

  constructor(
    private readonly api: API,
    private readonly options: ProgramOptions,
  ) {
    this.extensionsFile = path.posix.join(options.root, '__telefunc_extensions.ts')
  }

  /** Reads `telefuncFile` if it's new, and what changed on disk since the last time. */
  async refresh(telefuncFile: string, canChange: boolean): Promise<void> {
    const isNew = !this.current?.files.has(telefuncFile)
    this.telefuncFiles.add(telefuncFile)
    if (!this.current) {
      this.current = await this.load()
      return
    }
    // Not in a build: it takes a look at each file of the app.
    let changes: Changes = { changed: [], deleted: [], times: new Map() }
    if (canChange) changes = this.current.files.findChanges()
    if (!isNew && !this.isStale && changes.changed.length === 0 && changes.deleted.length === 0) return
    this.current = await this.reload(this.current, changes)
    this.isStale = false
  }

  includes(telefuncFile: string): boolean {
    return this.telefuncFiles.has(telefuncFile)
  }

  /** The next `refresh()` loads the program again, also if no file changed: one that was missing may be there. */
  invalidate(): void {
    this.isStale = true
  }

  get checker(): Checker {
    return this.compiled.getProject().checker
  }

  get compiled(): Compiled {
    return this.getLoaded().compiled
  }

  get declarations(): Declarations {
    return this.getLoaded().declarations
  }

  get namedTypes(): NamedTypes {
    return this.getLoaded().namedTypes
  }

  /** The app's files that may decide the types of `telefuncFile` */
  getDependencies(telefuncFile: string): Promise<string[]> {
    return this.getLoaded().files.getDependencies(telefuncFile)
  }

  private getLoaded(): Loaded {
    assert(this.current)
    return this.current
  }

  private async load(): Promise<Loaded> {
    const times: Times = new Map()
    const { settings, fileSystem } = await this.prepare(times)
    const snapshot = await this.api.createSnapshot({ createPrograms: [settings], fileSystem })
    return this.toLoaded(snapshot, snapshot.operation.createdPrograms[0], times)
  }

  private async reload(before: Loaded, { changed, deleted, times }: Changes): Promise<Loaded> {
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
    return this.toLoaded(snapshot, compiled, times)
  }

  private async toLoaded(snapshot: Snapshot, compiled: Loaded['compiled'], times: Times): Promise<Loaded> {
    const [names, namedTypes] = await Promise.all([
      compiled.getSourceFileNames(),
      NamedTypes.load(compiled.getProject().checker, getHelperTypesPath()),
    ])
    const files = new AppFiles(compiled, names, times, this.options.tsconfig)
    return { snapshot, compiled, files, declarations: new Declarations(compiled), namedTypes }
  }

  /** The program: the user's files, all telefunc files, our own types, and those of the installed packages. `times` gets
   *  the files' times before TypeScript reads them. */
  private async prepare(times: Times) {
    const { tsconfig } = this.options
    if (tsconfig) addTimes(times, [tsconfig])
    const { fileNames, options } = await this.readConfig()
    for (const file of fileNames) if (isTelefuncFilePath(file) && isTypeScriptFile(file)) this.telefuncFiles.add(file)
    const rootFiles = new Set([...fileNames, ...this.telefuncFiles, getHelperTypesPath(), this.extensionsFile])
    addTimes(times, rootFiles)
    return {
      settings: { rootFiles: [...rootFiles], compilerOptions: { ...options, ...FORCED_OPTIONS } },
      fileSystem: createFileSystemLayer([[this.extensionsFile, this.importExtensions()]]),
    }
  }

  private readConfig() {
    const { tsconfig, root } = this.options
    if (tsconfig) return this.api.parseConfigFile(tsconfig)
    const config = { compilerOptions: OPTIONS_WITHOUT_TSCONFIG, files: [] }
    return this.api.parseJsonConfigFileContent(config, { configDirectory: root })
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
