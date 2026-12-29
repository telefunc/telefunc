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

/** For a file that may have changed since TypeScript read it: it counts as changed at the next look. */
const UNKNOWN = -1

const DECLARATION_FILE = /\.d\.[cm]?ts$/

/** The files in a loaded TypeScript program that can change while the app is developed: when each was last changed, and
 *  what it imports. They're the app's own files, and those of packages that declare a type of a telefunction: the client of
 *  an ORM can be generated into `node_modules`. */
class AppFiles {
  private readonly times: Times
  private readonly imports = new Map<string, Promise<string[]>>()

  /** `names` are the files that TypeScript has read since `startedAt`. The `times` of some were taken before it did. */
  constructor(
    private readonly compiled: Compiled,
    names: readonly string[],
    times: Times,
    private readonly startedAt: number,
    private readonly tsconfig: string | undefined,
  ) {
    const read = new Set(names)
    if (tsconfig) read.add(tsconfig)
    this.times = new Map([...times].filter(([file]) => read.has(file)))
    this.add([...read].filter((file) => !file.includes('/node_modules/')))
  }

  /** From now on, a change of these files counts too. */
  add(files: Iterable<string>): void {
    for (const file of files) {
      if (this.has(file)) continue
      let time = getTime(file)
      if (time === undefined || time >= this.startedAt) time = UNKNOWN
      this.times.set(file, time)
    }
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

  /** The files that may decide the types of `file`: those that declare them, what it imports, and all that declare
   *  something globally in a `.d.ts` file */
  async getDependencies(file: string, declaring: Iterable<string>): Promise<string[]> {
    const found = new Set<string>()
    const add = async (added: string): Promise<void> => {
      if (found.has(added)) return
      found.add(added)
      const imports = await getOrCreate(this.imports, added, () => this.readImports(added))
      await Promise.all(imports.map(add))
    }
    const global = [...this.times.keys()].filter((file) => file === this.tsconfig || DECLARATION_FILE.test(file))
    await Promise.all([file, ...global, ...declaring].map(add))
    found.delete(file)
    return [...found]
  }

  private async readImports(file: string): Promise<string[]> {
    // The client of an ORM can be 20 MB. The types that such a file imports are found where they're declared.
    if (DECLARATION_FILE.test(file)) return []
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
    if (!times.has(file)) times.set(file, getTime(file))
  }
}

function getTime(file: string): number | undefined {
  return fs.statSync(file, { throwIfNoEntry: false })?.mtimeMs
}
