export { AppFiles, addTimes }
export type { Changes, Times }

import fs from 'node:fs'
import { isStringLiteral } from 'typescript/ast/is'
import type { Program as Compiled } from 'typescript/async'
import { getOrCreate } from '../../../../../utils/getOrCreate.js'

/** When each file was last changed: `undefined` for one that doesn't exist */
type Times = Map<string, number | undefined>
/** What changed on disk, and the times as they were at that look */
type Changes = { changed: string[]; deleted: string[]; times: Times }

/** For a file that TypeScript read before anybody looked at its time. It can have changed since, so it counts as
 *  changed at the next look. */
const NOT_TAKEN = -1

/** The app's own files in a loaded TypeScript program: when each was last changed, and what it imports. */
class AppFiles {
  private readonly times: Times
  private readonly imports = new Map<string, Promise<string[]>>()

  /** `names` are the files that TypeScript has read, and `times` were taken before it did. */
  constructor(
    private readonly compiled: Compiled,
    names: readonly string[],
    times: Times,
    private readonly tsconfig: string | undefined,
  ) {
    const files = names.filter((file) => !file.includes('/node_modules/'))
    if (tsconfig) files.push(tsconfig)
    this.times = new Map(files.map((file) => [file, NOT_TAKEN]))
    for (const [file, time] of times) if (this.times.has(file)) this.times.set(file, time)
  }

  has(file: string): boolean {
    return this.times.has(file)
  }

  /** What changed on disk since the program was loaded */
  findChanges(): Changes {
    const times: Times = new Map()
    addTimes(times, this.times.keys())
    const changes: Changes = { changed: [], deleted: [], times }
    for (const [file, now] of times) {
      if (now === this.times.get(file)) continue
      if (now === undefined) changes.deleted.push(file)
      else changes.changed.push(file)
    }
    return changes
  }

  /** The files that may decide the types of `file`: what it imports, and what's declared globally */
  async getDependencies(file: string): Promise<string[]> {
    const found = new Set<string>()
    const add = async (added: string): Promise<void> => {
      if (found.has(added)) return
      found.add(added)
      const imports = await getOrCreate(this.imports, added, () => this.readImports(added))
      await Promise.all(imports.map(add))
    }
    const global = [...this.times.keys()].filter((file) => file === this.tsconfig || file.endsWith('.d.ts'))
    await Promise.all([file, ...global].map(add))
    found.delete(file)
    return [...found]
  }

  private async readImports(file: string): Promise<string[]> {
    const { compiled } = this
    const source = await compiled.getSourceFile(file)
    const specifiers = source?.imports.filter(isStringLiteral) ?? []
    const modules = await Promise.all(
      specifiers.map((specifier) => compiled.getResolvedModuleFromModuleSpecifier(specifier, file)),
    )
    const imports: string[] = modules.flatMap((module) => module?.resolvedFileName ?? [])
    return imports.filter((imported) => this.has(imported))
  }
}

/** Adds the time of each file that isn't in `times` yet. */
function addTimes(times: Times, files: Iterable<string>): void {
  for (const file of files) {
    if (!times.has(file)) times.set(file, fs.statSync(file, { throwIfNoEntry: false })?.mtimeMs)
  }
}
