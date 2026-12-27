export { catalogQuery }
export type { CatalogRow }

type CatalogRow = {
  file: string | null
  foreignKeys: number
  tables: {
    name: string
    /** `shadow`: a table a virtual one keeps its data in; on D1, a `table` too. */
    type: 'table' | 'view' | 'shadow'
    sql: string | null
    /** `hidden`: `pragma_table_xinfo`'s, 2 or 3 for a generated column. */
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

const TYPE = `case when exists (select 1 from pragma_table_list(m.name) where type = 'shadow') then 'shadow' else m.type end`

const tables = (
  type: string,
) => `json((select json_group_array(json_object('name', m.name, 'type', ${type}, 'sql', m.sql,
    'columns', json((select json_group_array(json_array(c.name, c.type, c.pk, c.hidden, c."notnull")) from pragma_table_xinfo(m.name) c where c.hidden <> 1)),
    'keys', json((select json_group_array(json_array(f.id, f."table", f."from", f."to", f.on_update, f.on_delete)) from pragma_foreign_key_list(m.name) f))))
  from sqlite_schema m where m.type in ('table', 'view') and m.name not like 'sqlite\\_%' escape '\\' and m.name not like '\\_cf\\_%' escape '\\'))`

/** What `pragma_table_list`, `pragma_database_list` and `pragma_function_list` tell. */
const INTROSPECTED = {
  type: TYPE,
  file: `(select file from pragma_database_list where name = 'main')`,
  aggregates: `json((select json_group_array(distinct name) from pragma_function_list where type in ('a', 'w')))`,
  functions: `json((select json_group_array(distinct name) from pragma_function_list where not builtin and name <> 'like'))`,
}

/** The same on D1, which refuses them. */
const NOT_INTROSPECTED = { type: 'm.type', file: 'null', aggregates: 'null', functions: 'null' }

/** One query answering everything the catalog needs; `introspects`: the database isn't D1. */
function catalogQuery(introspects: boolean): string {
  if (introspects) return catalogQueryWith(INTROSPECTED)
  return catalogQueryWith(NOT_INTROSPECTED)
}

/** A subquery's JSON is embedded through `json()`: SQLite 3.54 embeds it as a string otherwise. */
const catalogQueryWith = ({ type, file, aggregates, functions }: typeof INTROSPECTED) => `select json_object(
  'file', ${file},
  'foreignKeys', (select foreign_keys from pragma_foreign_keys),
  'tables', ${tables(type)},
  'triggers', json((select json_group_array(json_array(tbl_name, sql)) from sqlite_schema where type = 'trigger')),
  'aggregates', ${aggregates},
  'functions', ${functions}
) as catalog`
