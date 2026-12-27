export { effectsOfFunctions }
export type { Known }

import { getOrCreate } from 'telefunc/__internal'
import { union, type Catalog, type Table } from '../../../core/catalog.js'
import { assert } from '../../../util/assert.js'
import type { RangeVar } from '../../../core/tree.js'
import type { TableSet } from '../../../core/vocabulary.js'
import type { FunctionRow, SupportFunction } from './query.js'
import {
  bodyOf,
  setsSettings,
  statementsOfBody,
  tablesReadByBody,
  tablesWrittenBy,
  type FunctionBody,
} from './functionBodies.js'

/** Fills in what a call of each function of the app's reads and writes (`Known`), and returns which may set their
 *  session's settings: what their bodies do in SQL or PL/pgSQL, with what the functions they call do,
 *  grown until no call adds a table; any table for another language, or written for defaults that don't parse. An
 *  aggregate does what its support functions do, as Postgres records every aggregate as written in C. */
function effectsOfFunctions(functions: FunctionRow[], known: Known): Set<string> {
  // Parsed once: each pass walks them again.
  const bodies = functions.map(({ name, writing, language, definition, support }): Parsed => {
    let body: FunctionBody | null = null
    if (definition !== null) body = language === 'sql' ? bodyOf(definition) : statementsOfBody('plpgsql', definition)
    return { name, writing, body, support }
  })
  for (const { name } of bodies) {
    known.reads.set(name, new Set())
    known.writes.set(name, new Set())
  }
  for (let grew = true; grew; ) {
    grew = false
    for (const parsed of bodies) {
      if (grown(known.reads, parsed.name, readByCall(parsed, known))) grew = true
      if (grown(known.writes, parsed.name, writtenByCall(parsed, known))) {
        known.catalog.writingFunctions.add(parsed.name)
        grew = true
      }
    }
  }
  return functionsSettingSession(bodies, known.unreadDefaults, known.catalog)
}

/** What the functions of the app's read and write so far, by name (`Catalog.functionReads`, `functionWrites`); `named`,
 *  the tables a name in their bodies may mean; `unreadDefaults`, those whose defaults don't parse. */
type Known = {
  reads: Map<string, TableSet>
  writes: Map<string, TableSet>
  named: (table: RangeVar) => Table[]
  catalog: Catalog
  unreadDefaults: ReadonlySet<string>
}

/** What a call of a function reads, given what the functions it calls read so far. */
function readByCall({ body, support }: Parsed, { reads, named, catalog }: Known): TableSet {
  return support ? readBySupport(support, reads) : tablesReadByBody(body, named, catalog)
}

/** What a call of a function writes, given what the functions it calls write so far. */
function writtenByCall({ name, writing, body, support }: Parsed, known: Known): TableSet {
  const { writes, named, catalog } = known
  if (known.unreadDefaults.has(name)) return 'all'
  if (support) return writtenBySupport(support, catalog, writes)
  return writing ? tablesWrittenBy(body?.statements ?? null, named, catalog) : new Set()
}

/** A function of the app's, its body parsed (`effectsOfFunctions()`). */
type Parsed = {
  name: string
  writing: boolean
  body: FunctionBody | null
  support: SupportFunction[] | null
}

/** The functions whose call may set their session's settings (`Catalog.functionsSettingSession`): a writing one whose
 *  body does or can't be read, or whose defaults don't parse, and one calling such a function. An aggregate calls its
 *  support functions; in C, a function computes a value (`Catalog.writingFunctions`). */
function functionsSettingSession(
  bodies: readonly Parsed[],
  unreadDefaults: ReadonlySet<string>,
  catalog: Catalog,
): Set<string> {
  const settingSession = new Set<string>()
  /** The functions each of the others calls, by name. */
  const calls = new Map<string, string[]>()
  for (const { name, writing, body, support } of bodies) {
    let called: string[] | undefined
    if (support) called = support.filter((s) => !s.ownC).map((s) => s.name)
    else if (writing && body && !unreadDefaults.has(name) && !setsSettings(body.statements))
      called = catalog.calls(body.statements)
    if (called) {
      const bucket = getOrCreate(calls, name, () => [])
      for (const each of called) bucket.push(each)
    } else if (writing) settingSession.add(name)
  }
  for (let grew = true; grew; ) {
    grew = false
    for (const [name, called] of calls) {
      if (settingSession.has(name) || !called.some((other) => settingSession.has(other))) continue
      settingSession.add(name)
      grew = true
    }
  }
  return settingSession
}

/** Adds `tables` to the tables `sets` holds for `name`: whether they grew. */
function grown(sets: Map<string, TableSet>, name: string, tables: TableSet): boolean {
  const before = sets.get(name)
  assert(before)
  const after = union([before, tables])
  if (after === before || (after !== 'all' && before !== 'all' && after.size === before.size)) return false
  sets.set(name, after)
  return true
}

/** What an aggregate's support functions of the app's read: Postgres's own C functions read nothing. */
function readBySupport(support: SupportFunction[], reads: Map<string, TableSet>): TableSet {
  return union(support.map((s) => (s.ownC ? new Set<string>() : (reads.get(s.name) ?? 'all'))))
}

/** What an aggregate's support functions of the app's write. */
function writtenBySupport(support: SupportFunction[], catalog: Catalog, writes: Map<string, TableSet>): TableSet {
  const writers = support.filter((s) => !s.ownC && catalog.writingFunctions.has(s.name))
  return union(writers.map((s) => writes.get(s.name) ?? 'all'))
}
