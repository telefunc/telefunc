export { AppFiles }

import fs from 'node:fs'
import { isStringLiteral } from 'typescript/ast/is'
import type { Program as Compiled } from 'typescript/sync'
import { getOrCreate } from '../../../../../utils/getOrCreate.js'

type Changes = { changed: string[]; deleted: string[] }

/** The app's own files in a loaded TypeScript program: when each was last changed, and what it imports. */
class AppFiles {
  private readonly modified: ReadonlyMap<string, number | undefined>
  private readonly imports = new Map<string, string[]>()

  constructor(
    private readonly compiled: Compiled,
    private readonly tsconfig: string | undefined,
  ) {
    const files: string[] = compiled.getSourceFileNames().filter((file) => !file.includes('/node_modules/'))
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
  getDependencies(file: string): string[] {
    const global = [...this.modified.keys()].filter((file) => file === this.tsconfig || file.endsWith('.d.ts'))
    const found = new Set([file, ...global])
    // This loop also goes over the files that it adds
    for (const importer of found) {
      const imports = getOrCreate(this.imports, importer, () => this.readImports(importer))
      for (const imported of imports) found.add(imported)
    }
    found.delete(file)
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
}

function getModified(file: string): number | undefined {
  return fs.statSync(file, { throwIfNoEntry: false })?.mtimeMs
}
