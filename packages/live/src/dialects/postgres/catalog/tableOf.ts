export { tableOf }

import type { Column, Table } from '../../../core/catalog.js'
import { quote } from '../../../core/tree.js'
import { columnCollation, ownCollation } from './collations.js'
import type { CatalogRow } from './query.js'
import { changesNewRow } from './triggers.js'

function columnOf(row: CatalogRow['tables'][number]['columns'][number], database: CatalogRow): Column {
  const [name, category, type, sqlType, collation, deterministic, notNull, generated, ...rest] = row
  const [baseSchema, baseName, typmod, collationSchema, provider, locale, element, labels] = rest
  const column: Column = {
    name,
    category,
    type,
    sqlType,
    base: [baseSchema, baseName],
    collation:
      collationSchema === null
        ? ownCollation(database)
        : columnCollation({ provider, locale, deterministic }, database),
    notNull,
    generated,
  }
  // A `char(n)`'s modifier is `n` plus a 4-byte header.
  if (baseName === 'bpchar' && typmod >= 4) column.charLength = typmod - 4
  if (collationSchema !== null) column.collationName = `${quote(collationSchema)}.${quote(collation)}`
  if (labels) column.labels = labels
  if (element) {
    const [category, type, sqlType, schema] = element
    column.element = { ...column, category, type, sqlType, base: [schema, type] }
  }
  return column
}

/** A table or view as the catalog query tells it, before what names other tables (`loadCatalog()`'s second pass). */
function tableOf(t: CatalogRow['tables'][number], database: CatalogRow): Table {
  const columns = t.columns.map((column) => columnOf(column, database))
  return {
    id: `${t.schema}.${t.name}`,
    sqlName: `${quote(t.schema)}.${quote(t.name)}`,
    columns,
    column: new Map(columns.map((c) => [c.name, c])),
    primaryKey: t.primaryKey ?? [],
    isView: t.view !== null,
    alsoReads: new Set(),
    alsoWrites: { insert: new Set(), update: new Set(), delete: new Set(), truncate: new Set() },
    referencedBy: (t.referencedBy ?? []).map(([table, columns, parentColumns, onDelete, onUpdate]) => ({
      table,
      ...(columns.length === 1 ? { column: columns[0], parentColumn: parentColumns[0] } : {}),
      onDelete,
      onUpdate,
    })),
    ancestors: [],
    descendants: [],
    partitionKey: new Set(t.partitionKey ?? []),
    updateChangesOtherColumns: changesNewRow(t, 'update'),
    insertChangesOtherColumns: changesNewRow(t, 'insert'),
  }
}
