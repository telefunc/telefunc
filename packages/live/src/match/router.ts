export { Router }

import { getOrCreate } from 'telefunc/__internal'
import type { Column } from '../core/catalog.js'
import { keyOf, valueKey } from '../core/types.js'
import { PRECISION_BUDGET, type Change, type Row } from '../core/vocabulary.js'
import type { LiveRead } from './liveRead.js'
import type { OperandValue } from './operands.js'
import type { Alias, Route } from './readShape.js'

/** The live reads of one table: by the value each requires of a column, and those that require none. A column is
 *  the catalog's: a table created again gets new columns, maybe comparing their values otherwise. */
type TableIndex = {
  byColumn: Map<Column, Map<string, Set<LiveRead>>>
  unrouted: Set<LiveRead>
}

/** Where a read is filed: in `set`, of `table`'s index when it has one, and when `set` is a value's, under `owner.key`
 *  in `owner.byValue`. */
type Filing = {
  set: Set<LiveRead>
  table?: string
  owner?: { byValue: Map<string, Set<LiveRead>>; key: string }
}

/** The longest a write keeps the server from its other work while the live reads are told of it. */
const MAX_BLOCKED_MS = 20

/** Finds the live reads a change can reach without visiting the others: a read filtering `user_id = 7` is only
 *  looked at for changes to rows whose `user_id` was or is 7. */
class Router {
  private readonly tables = new Map<string, TableIndex>()
  /** Reads that may read any table. */
  private readonly everyTable = new Set<LiveRead>()
  /** Where each read is filed, to remove it (and the index entry it leaves empty). */
  private readonly filings = new Map<LiveRead, Filing[]>()
  /** The number of the first change each read is told of: those before were made before it started. */
  private readonly firstChange = new Map<LiveRead, number>()
  /** The changes the reads aren't told of yet, oldest first. */
  private readonly waiting: Change[] = []
  /** How many changes they were told of. */
  private told = 0
  private later: ReturnType<typeof setTimeout> | undefined

  add(read: LiveRead): void {
    this.firstChange.set(read, this.told + this.waiting.length)
    this.file(read)
  }

  private file(read: LiveRead): void {
    const filings: Filing[] = []
    const file = (filing: Filing) => {
      filing.set.add(read)
      filings.push(filing)
    }
    const { aliases, alsoReads } = read.shape
    if (alsoReads === 'all') file({ set: this.everyTable })
    else for (const table of alsoReads) file({ set: this.index(table).unrouted, table })
    for (const alias of aliases) {
      const table = alias.table.id
      const route = read.operands && this.narrowestRoute(alias, read.operands)
      if (!route) {
        file({ set: this.index(table).unrouted, table })
        continue
      }
      if (route.keys.size === 0) continue
      const byValue = getOrCreate(this.index(table).byColumn, route.column, () => new Map())
      for (const key of route.keys)
        file({ set: getOrCreate(byValue, key, () => new Set()), table, owner: { byValue, key } })
    }
    this.filings.set(read, filings)
  }

  /** Files `read` again, now that its operands are known. */
  refile(read: LiveRead): void {
    if (!this.filings.has(read)) return
    this.unfile(read)
    this.file(read)
  }

  remove(read: LiveRead): void {
    this.firstChange.delete(read)
    this.unfile(read)
  }

  private unfile(read: LiveRead): void {
    const filings = this.filings.get(read) ?? []
    const touched = new Set<string>()
    for (const { set, table, owner } of filings) {
      set.delete(read)
      if (owner && set.size === 0) owner.byValue.delete(owner.key)
      if (table !== undefined) touched.add(table)
    }
    for (const table of touched) this.prune(table)
    this.filings.delete(read)
  }

  /** Whether a live read reads `table`. */
  watches(table: string): boolean {
    if (this.everyTable.size > 0) return true
    const index = this.tables.get(table)
    return !!index && (index.unrouted.size > 0 || index.byColumn.size > 0)
  }

  /** Tells the live reads of `changes`: at once, or a part at a time when that takes long, so that the server goes on
   *  with its other work in between. */
  route(changes: Change[]): void {
    for (const change of changes) this.waiting.push(change)
    if (!this.later || this.waiting.length > PRECISION_BUDGET) this.tellWaiting()
  }

  private tellWaiting(): void {
    const start = performance.now()
    for (let change = this.waiting.shift(); change; change = this.waiting.shift()) {
      this.tell(change)
      const isLong = performance.now() - start > MAX_BLOCKED_MS
      if (isLong && this.waiting.length <= PRECISION_BUDGET) break
    }
    if (this.waiting.length === 0) return
    this.later ??= setTimeout(() => {
      this.later = undefined
      this.tellWaiting()
    })
  }

  private tell(change: Change): void {
    const number = this.told++
    for (const read of this.readsReachedBy(change)) {
      const first = this.firstChange.get(read)
      if (first !== undefined && number >= first) read.consider(change)
    }
  }

  private readsReachedBy(change: Change): Set<LiveRead> {
    const reached = new Set(this.everyTable)
    for (const index of this.indexesOf(change.table)) addReached(index, change, reached)
    return reached
  }

  /** The indexes of `table`, or of each when it's `*`. */
  private indexesOf(table: string): Iterable<TableIndex> {
    if (table === '*') return this.tables.values()
    const index = this.tables.get(table)
    if (!index) return []
    return [index]
  }

  /** Of `alias`'s routes, the one allowing the fewest values, which the fewest changes reach. */
  private narrowestRoute(
    alias: Alias,
    operands: readonly OperandValue[],
  ): { column: Column; keys: Set<string> } | undefined {
    let route: { column: Column; keys: Set<string> } | undefined
    for (const r of alias.routes) {
      const keys = this.keysOf(r, operands)
      if (keys && (!route || keys.size < route.keys.size)) route = { column: r.column, keys }
    }
    return route
  }

  /** The keys of the values a route allows; `undefined` when one isn't known. */
  private keysOf(route: Route, operands: readonly OperandValue[]) {
    const texts = textsOf(route, operands)
    if (!Array.isArray(texts)) return undefined
    const keys = new Set<string>()
    for (const text of texts) {
      // `NULL` equals nothing: such a read matches no row.
      if (text === null) continue
      if (typeof text !== 'string') return undefined
      const key = valueKey(text, route.column)
      if (key === undefined) return undefined
      keys.add(key)
    }
    return keys
  }

  private index(table: string): TableIndex {
    return getOrCreate(this.tables, table, () => ({ byColumn: new Map(), unrouted: new Set() }))
  }

  /** Drops the entries of `table` no read is filed under, the columns of a table dropped since included. */
  private prune(table: string): void {
    const index = this.tables.get(table)
    if (!index) return
    for (const [column, byValue] of index.byColumn) if (byValue.size === 0) index.byColumn.delete(column)
    if (index.unrouted.size === 0 && index.byColumn.size === 0) this.tables.delete(table)
  }
}

/** The values `route` allows, as the read's `operands` tell them. */
function textsOf(route: Route, operands: readonly OperandValue[]): OperandValue | OperandValue[] {
  if (route.kind === 'anyOf') return operands[route.anyOf]
  return route.values.map((value) => {
    if (value.kind !== 'operand') return undefined
    return operands[value.index]
  })
}

function addReached({ unrouted, byColumn }: TableIndex, change: Change, reached: Set<LiveRead>): void {
  for (const read of unrouted) reached.add(read)
  for (const [column, byValue] of byColumn)
    for (const reads of readsOfValues(change, column, byValue)) for (const read of reads) reached.add(read)
}

/** The reads of `byValue` that require a value of `column` the changed row had or has. */
function readsOfValues(change: Change, column: Column, byValue: Map<string, Set<LiveRead>>): Iterable<Set<LiveRead>> {
  const keys = rowsOf(change).map((row) => keyOf(row[column.name], column))
  // An unknown value may be any of them; a `NULL` is none of them.
  if (keys.length === 0 || keys.includes(undefined)) return byValue.values()
  return keys.filter((key) => typeof key === 'string').flatMap((key) => byValue.get(key) ?? [])
}

function rowsOf(change: Change): Row[] {
  switch (change.kind) {
    case 'insert':
      return [change.new]
    case 'update':
      return [change.old, change.new]
    case 'delete':
      return [change.old]
    case 'unknown':
    case 'schema':
      return []
  }
}
