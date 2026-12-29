export { AppFiles }
export type { Changes }

import fs from 'node:fs'
import { isStringLiteral } from 'typescript/ast/is'
import type { Program as Compiled } from 'typescript/async'
import { getOrCreate } from '../../../../../utils/getOrCreate.js'

type Changes = { changed: string[]; deleted: string[] }

/** The app's own files in a loaded TypeScript program: when each was last changed, and what it imports. */
class AppFiles {
  private readonly modified: ReadonlyMap<string, number | undefined>
  private readonly imports = new Map<string, Promise<string[]>>()

  constructor(
    private readonly compiled: Compiled,
    names: readonly string[],
    private readonly tsconfig: string | undefined,
  ) {
    const files = names.filter((file) => !file.includes('/node_modules/'))
    if (tsconfig) files.push(tsconfig)
    this.modified = new Map(files.map((file) => [file, getModified(file)]))
  }

  has(file: string): boolean {
    return this.modified.has(file)
  }

  /** What changed on disk since the program was loaded */
  findChanges(): Changes {
    const changes: Changes = { changed: [], deleted: [] }
    for (const [file, before] of this.modified) {
      const now = getModified(file)
      if (now === before) continue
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
    const global = [...this.modified.keys()].filter((file) => file === this.tsconfig || file.endsWith('.d.ts'))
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

function getModified(file: string): number | undefined {
  return fs.statSync(file, { throwIfNoEntry: false })?.mtimeMs
}
