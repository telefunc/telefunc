export { effectsOfFunctions }
export type { Known }

import { getOrCreate } from 'telefunc/__internal'
import { union, type Catalog, type Table } from '../../../core/catalog.js'
import { assert } from '../../../util/assert.js'
import { namesOf, walk, type Node, type RangeVar } from '../../../core/tree.js'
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
 *  session's settings, and the types of those whose value the session decides (`Catalog.sessionFunctions`): what their
 *  bodies do in SQL or PL/pgSQL, with what the functions they call do, grown until no call adds a table; any table for
 *  another language, or written for defaults that don't parse. An aggregate does what its support functions do, as
 *  Postgres records every aggregate as written in C. */
function effectsOfFunctions(
  functions: FunctionRow[],
  known: Known,
): { settingSession: Set<string>; ofSession: SessionFunctions } {
  // Parsed once: each pass walks them again.
  const bodies = functions.map((row): Parsed => {
    const { name, writing, returns, support } = row
    return { name, writing, body: parsedBody(row), returns, support }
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
  return {
    settingSession: functionsSettingSession(bodies, known.unreadDefaults, known.catalog),
    ofSession: sessionFunctionsOf(bodies, known),
  }
}

/** The body of a function of the app's; `null` when it can't be read. */
function parsedBody({ language, definition }: FunctionRow): FunctionBody | null {
  if (definition === null) return null
  if (language === 'sql') return bodyOf(definition)
  return statementsOfBody('plpgsql', definition)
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
  if (support) return readBySupport(support, reads)
  return tablesReadByBody(body, named, catalog)
}

/** What a call of a function writes, given what the functions it calls write so far. */
function writtenByCall({ name, writing, body, support }: Parsed, known: Known): TableSet {
  const { writes, named, catalog } = known
  if (known.unreadDefaults.has(name)) return 'all'
  if (support) return writtenBySupport(support, catalog, writes)
  if (!writing) return new Set()
  return tablesWrittenBy(body?.statements ?? null, named, catalog)
}

/** A function of the app's, its body parsed (`effectsOfFunctions()`). */
type Parsed = {
  name: string
  writing: boolean
  body: FunctionBody | null
  returns: FunctionRow['returns']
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

type SessionFunctions = Map<string, FunctionRow['returns']>

/** The functions of `Catalog.sessionFunctions`, with the type each returns: grown until no body adds one that calls
 *  only those found before. */
function sessionFunctionsOf(bodies: readonly Parsed[], known: Known): SessionFunctions {
  const byName = new Map<string, Parsed[]>()
  for (const parsed of bodies) getOrCreate(byName, parsed.name, () => []).push(parsed)
  const found: SessionFunctions = new Map()
  for (let grew = true; grew; ) {
    grew = false
    for (const [name, overloads] of byName) {
      const [first, ...others] = overloads
      assert(first)
      if (found.has(name) || !overloads.every((overload) => isOfSession(overload, found, known))) continue
      if (others.some(({ returns }) => returns.join('.') !== first.returns.join('.'))) continue
      found.set(name, first.returns)
      grew = true
    }
  }
  return found
}

/** Whether the session decides the value of a function: its body reads no table, and calls `current_setting()` and
 *  functions of `found` only. */
function isOfSession(
  { name, body }: Parsed,
  found: SessionFunctions,
  { reads, unreadDefaults, catalog }: Known,
): boolean {
  const read = reads.get(name)
  if (!body || unreadDefaults.has(name) || read === 'all' || read?.size !== 0) return false
  const called = catalog.calls(body.statements)
  return called.every((each) => each === 'current_setting' || found.has(each)) && !readsClock(body.statements)
}

/** The types a quoted constant may name the current time in: `'today'::date`. */
const TIME_TYPES = new Set(['date', 'time', 'timetz', 'timestamp', 'timestamptz'])

/** Whether `statements` may read the time without calling a function: `CURRENT_DATE`, `'now'::timestamp`. */
function readsClock(statements: Node[]): boolean {
  let reads = false
  walk(statements, (key, value) => {
    if (key === 'SQLValueFunction' && !String(value.op).endsWith('USER')) reads = true
    if (key === 'TypeCast' && TIME_TYPES.has(namesOf(value.typeName.names).at(-1) ?? '')) reads = true
  })
  return reads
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
  const readers = support.filter((s) => !s.ownC)
  return union(readers.map((s) => reads.get(s.name) ?? 'all'))
}

/** What an aggregate's support functions of the app's write. */
function writtenBySupport(support: SupportFunction[], catalog: Catalog, writes: Map<string, TableSet>): TableSet {
  const writers = support.filter((s) => !s.ownC && catalog.writingFunctions.has(s.name))
  return union(writers.map((s) => writes.get(s.name) ?? 'all'))
}
