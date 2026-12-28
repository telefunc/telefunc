export { catalogQuery }
export type { CatalogRow }

type CatalogRow = {
  file: string | null
  /** `null` on D1. */
  schemaVersion: number | null
  foreignKeys: number
  tables: {
    name: string
    /** `shadow`: a table a virtual one keeps its data in. */
    type: 'table' | 'view' | 'virtual' | 'shadow'
    sql: string | null
    /** `hidden`: `pragma_table_xinfo`'s, 2 or 3 for a generated column. None of a view or virtual table that can't be
     *  read, nor of some views beside it. */
    columns: [name: string, type: string, primaryKey: number, hidden: number, notNull: number][]
    keys: [
      id: number,
      parent: string,
      column: string,
      parentColumn: string | null,
      onUpdate: string,
      onDelete: string,
    ][]
  }[]
  triggers: [table: string, sql: string][]
  /** Aggregate and window functions: a window-only one (`row_number()`) is never called without `OVER`. `null` on D1. */
  aggregates: string[] | null
  /** The app's own functions, but `like()`, which `PRAGMA case_sensitive_like` replaces. `null` on D1, which has none. */
  functions: string[] | null
}

/** `pragma_table_xinfo` fails for a view that can't be read (its table was dropped), and the whole query with it:
 *  `pragma_table_list` gives such a view no columns (`ncol`), nor a virtual table whose module isn't loaded. */
const TABLES = `json((with listed as materialized (select name, type, ncol from pragma_table_list where schema = 'main')
  select json_group_array(json_object('name', m.name, 'type', l.type, 'sql', m.sql,
    'columns', json(case when l.ncol = 0 then '[]' else (
      select json_group_array(json_array(c.name, c.type, c.pk, c.hidden, c."notnull"))
      from pragma_table_xinfo(m.name) c where c.hidden <> 1) end),
    'keys', json((
      select json_group_array(json_array(f.id, f."table", f."from", f."to", f.on_update, f.on_delete))
      from pragma_foreign_key_list(m.name) f))))
  from sqlite_schema m join listed l on l.name = m.name
  where m.type in ('table', 'view')
    and m.name not like 'sqlite\\_%' escape '\\' and m.name not like '\\_cf\\_%' escape '\\'))`

/** What only the database's own pragmas tell. */
const INTROSPECTED = {
  file: `(select file from pragma_database_list where name = 'main')`,
  schemaVersion: '(select schema_version from pragma_schema_version)',
  aggregates: `json((select json_group_array(distinct name) from pragma_function_list where type in ('a', 'w')))`,
  functions: `json((select json_group_array(distinct name) from pragma_function_list
    where not builtin and name <> 'like'))`,
}

/** The same on D1, which refuses them. */
const NOT_INTROSPECTED = { file: 'null', schemaVersion: 'null', aggregates: 'null', functions: 'null' }

/** One query answering everything the catalog needs; `introspects`: the database isn't D1. */
function catalogQuery(introspects: boolean): string {
  if (introspects) return catalogQueryWith(INTROSPECTED)
  return catalogQueryWith(NOT_INTROSPECTED)
}

/** A subquery's JSON is embedded through `json()`: SQLite 3.54 embeds it as a string otherwise. */
const catalogQueryWith = ({ file, schemaVersion, aggregates, functions }: typeof INTROSPECTED) => `select json_object(
  'file', ${file},
  'schemaVersion', ${schemaVersion},
  'foreignKeys', (select foreign_keys from pragma_foreign_keys),
  'tables', ${TABLES},
  'triggers', json((select json_group_array(json_array(tbl_name, sql)) from sqlite_schema where type = 'trigger')),
  'aggregates', ${aggregates},
  'functions', ${functions}
) as catalog`
