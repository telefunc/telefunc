export { catalogOf }
export type { CatalogStart }

import { getOrCreate } from 'telefunc/__internal'
import type { TableSet } from '../../../core/vocabulary.js'
import type { Node } from '../../../core/tree.js'

import { accessOf, type Catalog, type Table } from '../../../core/catalog.js'
import type { RangeVar } from '../../../core/tree.js'
import { assert } from '../../../util/assert.js'
import { POSTGRES } from '../dialect.js'
import { postgresConstants } from '../functions.js'
import { snapshotPerAt } from '../plan/settings.js'
import { ownCollation } from './collations.js'
import { callsIn, overloadsOf } from './functionCalls.js'
import type { CatalogRow } from './query.js'
import { tableOf } from './tableOf.js'

/** The tables and views of `pg_catalog` holding the schema alone, unlike `pg_stat_user_tables` or `pg_locks`. */
const SCHEMA_TABLES = new Set(
  [
    ['class', 'namespace', 'attribute', 'attrdef', 'type', 'enum', 'range', 'collation', 'description', 'depend'],
    ['index', 'constraint', 'inherits', 'partitioned_table', 'proc', 'aggregate', 'trigger', 'rewrite', 'policy'],
    ['extension', 'language', 'am', 'opclass', 'operator', 'cast', 'database', 'authid', 'auth_members'],
    ['tables', 'views', 'matviews', 'indexes', 'policies', 'rules', 'roles', 'user'],
  ]
    .flat()
    .map((name) => `pg_${name}`),
)

/** The catalog with its tables and functions, before what the text of one names of others (`loadCatalog()`). */
type CatalogStart = {
  catalog: Catalog
  /** The tables a name may mean, whatever the `search_path`. */
  anySchema: (table: RangeVar) => Table[]
  functions: ReturnType<typeof functionsOf>
}

function catalogOf(row: CatalogRow): CatalogStart {
  const tables = new Map<string, Table>()
  const byName = new Map<string, Table[]>()
  for (const t of row.tables) {
    const table = tableOf(t, row)
    tables.set(table.id, table)
    getOrCreate(byName, t.name, () => []).push(table)
  }
  const anySchema = (table: RangeVar): Table[] => {
    if (!table.schemaname) return byName.get(table.relname) ?? []
    const found = tables.get(`${table.schemaname}.${table.relname}`)
    return found ? [found] : []
  }
  const functions = functionsOf(row)
  const catalog: Catalog = {
    dialect: POSTGRES,
    database: row.database,
    role: row.role,
    access: accessOf(row.access),
    schemas: new Set(row.schemas),
    serverVersion: row.serverVersion,
    constants: postgresConstants(ownCollation(row)),
    tables,
    functions: new Set(row.functions.map((f) => f.name)),
    writingFunctions: functions.writing,
    functionReads: functions.reads,
    functionWrites: functions.writes,
    functionsSettingSession: new Set(),
    committingProcedures: new Set(row.functions.filter((f) => f.committing).map((f) => f.name)),
    calls: functions.calledIn,
    volatileFunctions: functions.volatile,
    setReturningFunctions: new Set(row.setReturningFunctions),
    aggregates: new Set(row.aggregates),
    defaultSearchPath: row.searchPath,
    snapshotPer: snapshotPerAt(row.isolation),
    domainBases: domainBasesOf(row),
    find(table, searchPath) {
      const named = this.named(table, searchPath)
      return named.length === 1 ? named[0] : undefined
    },
    named(table, searchPath) {
      const inPath = searchPath?.map((schema) => tables.get(`${schema}.${table.relname}`)).find(Boolean)
      return table.schemaname || !inPath ? anySchema(table) : [inPath]
    },
    describesSchema({ schemaname = 'pg_catalog', relname }) {
      if (schemaname === 'information_schema') return true
      return schemaname === 'pg_catalog' && SCHEMA_TABLES.has(relname)
    },
  }
  return { catalog, anySchema, functions }
}

/** What the catalog query tells of the database's functions. */
function functionsOf(row: CatalogRow) {
  const { overloads, unreadDefaults } = overloadsOf(row.functions)
  return {
    /** What each reads and writes, once known. */
    reads: new Map<string, TableSet>(),
    writes: new Map<string, TableSet>(),
    /** Those whose arguments' defaults don't parse: they may call anything. */
    unreadDefaults,
    writing: new Set([...row.functions.filter((f) => f.writing).map((f) => f.name), ...unreadDefaults]),
    // An aggregate is as volatile as its support functions: Postgres records every one as immutable.
    volatile: new Set([
      ...row.volatileFunctions,
      ...row.functions.filter((f) => f.support?.some((s) => s.volatile)).map((f) => f.name),
      ...unreadDefaults,
    ]),
    calledIn: (node: unknown) => callsIn(node, overloads),
    /** `called`, with the functions the defaults of any of their overloads call: their calls aren't known. */
    withDefaultCalls(called: string[]): string[] {
      const defaults: Node[] = []
      for (const name of called) for (const overload of overloads.get(name) ?? []) defaults.push(...overload.defaults)
      return [...called, ...callsIn(defaults, overloads)]
    },
  }
}

/** `Catalog.domainBases`. */
function domainBasesOf(row: CatalogRow): Catalog['domainBases'] {
  const domains = new Map<string, { schema: string; base: readonly [string, string] }[]>()
  for (const [schema, name, baseSchema, baseName] of row.domains)
    getOrCreate(domains, name, () => []).push({ schema, base: [baseSchema, baseName] })
  return ([first, second]) => {
    const schema = second === undefined ? undefined : first
    const name = second ?? first
    assert(name !== undefined)
    return (domains.get(name) ?? []).filter((d) => schema === undefined || d.schema === schema).map((d) => d.base)
  }
}
