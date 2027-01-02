// The export map serves the server entries on Cloudflare Workers: wrangler resolves with the `workerd`, `worker` and
// `browser` conditions, and an entry's `browser` file is the client stub. A bundler takes in every module an entry
// imports, dynamically too: an entry of one SQL dialect carries none of the other's parser.

import assert from 'node:assert'
import { readFileSync } from 'node:fs'
import { dirname, relative, resolve, sep } from 'node:path'
import { fileURLToPath } from 'node:url'
import { describe, expect, it } from 'vitest'

type Entry = Record<string, string>
const root = dirname(fileURLToPath(import.meta.url))
const { exports, imports } = JSON.parse(readFileSync(resolve(root, 'package.json'), 'utf8')) as {
  exports: Record<string, string | Entry>
  imports: Record<string, Entry>
}
const serverEntries = Object.entries(exports).filter(
  (entry): entry is [string, Entry] => typeof entry[1] === 'object' && 'browser' in entry[1],
)

describe('@telefunc/live exports', () => {
  it('has server entries with a browser stub', () => {
    expect(serverEntries.map(([path]) => path)).toEqual([
      '.',
      './drizzle/postgres',
      './drizzle/sqlite',
      './kysely/postgres',
      './kysely/sqlite',
      './prisma/postgres',
      './prisma/sqlite',
    ])
  })
  for (const [path, entry] of serverEntries) {
    it(`serves ${path} to workerd`, () => {
      const conditions = Object.keys(entry)
      for (const condition of ['workerd', 'worker']) {
        expect(entry[condition]).toBe(entry.default)
        expect(conditions.indexOf(condition)).toBeLessThan(conditions.indexOf('browser'))
      }
    })
  }
  for (const [path, entry] of serverEntries.filter(([path]) => path.endsWith('/postgres'))) {
    it(`keeps SQLite out of ${path}`, () => {
      assert(entry.default)
      const reached = reachedFrom(entry.default)
      expect(reached.filter((file) => /sqlite|sqlparser|d1\.js/i.test(file))).toEqual([])
      expect(reached).toContain('dist/dialects/postgres/libpg-query.js')
    })
  }
  for (const [path, entry] of serverEntries.filter(([path]) => path.endsWith('/sqlite'))) {
    it(`keeps Postgres out of ${path}`, () => {
      assert(entry.default)
      const reached = reachedFrom(entry.default)
      expect(reached.filter((file) => /postgres|pglite|\/pg|libpg-query/i.test(file))).toEqual([])
      expect(reached).toContain('dist/dialects/sqlite/engine.js')
    })
  }
})

const IMPORT = /^(?:import|export)\s[^;]*?\bfrom\s*'([^']+)'|^import\s*'([^']+)'|\bimport\(\s*'([^']+)'\s*\)/gm

/** The built files `entry` imports, statically or dynamically, through every condition of the package's own `#`
 *  imports; and the packages they import, by name. */
function reachedFrom(entry: string): string[] {
  const reached = new Set<string>()
  const files = [resolve(root, entry)]
  for (const file of files) {
    const name = relative(root, file).split(sep).join('/')
    if (reached.has(name)) continue
    reached.add(name)
    for (const match of readFileSync(file, 'utf8').matchAll(IMPORT)) {
      const specifier = match.slice(1).find((group) => group !== undefined)
      assert(specifier)
      if (specifier.startsWith('#')) {
        const targets = imports[specifier]
        assert(targets)
        for (const [condition, target] of Object.entries(targets))
          if (condition !== 'types') files.push(resolve(root, target))
      } else if (!specifier.startsWith('.')) reached.add(specifier)
      else if (specifier.endsWith('.js')) files.push(resolve(dirname(file), specifier))
      else
        reached.add(
          relative(root, resolve(dirname(file), specifier))
            .split(sep)
            .join('/'),
        )
    }
  }
  return [...reached]
}
