export { tableOf }

import type { Column, Table } from '../../../core/catalog.js'
import { foldAscii } from '../../../core/collation.js'
import { quote } from '../../../core/tree.js'
import { declaredCollation, type Definition } from './definitions.js'
import type { CatalogRow } from './query.js'

/** SQLite's names for a column's affinity, with the category its values compare as. One without affinity (`blob`) holds
 *  values of any storage class, which compare by class first. */
const CATEGORIES = { integer: 'N', real: 'N', numeric: 'N', text: 'S', blob: 'X' } as const

/** A column's type name decides its affinity, and `ANY` in a `STRICT` table has none. */
function affinityOf(type: string, strict: boolean): keyof typeof CATEGORIES {
  const t = type.toUpperCase()
  if (strict && t === 'ANY') return 'blob'
  if (t.includes('INT')) return 'integer'
  if (t.includes('CHAR') || t.includes('CLOB') || t.includes('TEXT')) return 'text'
  if (t === '' || t.includes('BLOB')) return 'blob'
  // spellcheck-ignore: `DOUB` is in SQLite's rule
  if (t.includes('REAL') || t.includes('FLOA') || t.includes('DOUB')) return 'real'
  return 'numeric'
}

/** A column's values as the matcher compares them: by its affinity, and for text by its collation. */
function columnOf(
  name: string,
  type: string,
  collation: string | undefined,
  { strict, ...column }: { strict: boolean } & Pick<Column, 'generated' | 'notNull'>,
): Column {
  const affinity = affinityOf(type, strict)
  const isNocase = collation === 'nocase'
  const isText = affinity === 'text'
  return {
    name,
    ...(collation && { collationName: quote(collation) }),
    category: CATEGORIES[affinity],
    type: affinity,
    sqlType: affinity,
    base: ['main', affinity],
    collation: {
      source: 'column',
      orderable: true,
      // `RTRIM` and collations of the app's call different strings equal in ways the matcher doesn't reproduce.
      deterministic: !isText || collation === 'binary' || isNocase,
      ...(isText && isNocase && { foldsAscii: true }),
      casing: 'ascii',
    },
    ...column,
  }
}

/** A table or view as `pragma_table_xinfo` and its `CREATE TABLE` (`definition`, when read) tell. */
function tableOf(t: CatalogRow['tables'][number], definition: Definition | undefined): Table {
  const name = foldAscii(t.name)
  const keys = t.columns.filter(([, , primaryKey]) => primaryKey > 0)
  const columns = t.columns.map(([column, type, primaryKey, hidden, notNull]) => {
    const isRowid = primaryKey === 1 && keys.length === 1 && type.toUpperCase() === 'INTEGER'
    return columnOf(foldAscii(column), type, declaredCollation(definition, foldAscii(column)), {
      // A table whose definition can't be read may be `STRICT`.
      strict: definition?.kind !== 'ordinary' || definition.strict,
      generated: hidden === 2 || hidden === 3,
      notNull: notNull === 1 || (isRowid && definition?.kind === 'ordinary' && !definition.descendingKey),
    })
  })
  return {
    id: `main.${name}`,
    sqlName: `${quote('main')}.${quote(name)}`,
    columns,
    column: new Map(columns.map((c) => [c.name, c])),
    primaryKey: keys.toSorted(([, , a], [, , b]) => a - b).map(([column]) => foldAscii(column)),
    isView: t.type === 'view',
    alsoReads: new Set(),
    alsoWrites: { insert: new Set(), update: new Set(), delete: new Set(), truncate: new Set() },
    referencedBy: [],
    ancestors: [],
    descendants: [],
    partitionKey: new Set(),
    updateChangesOtherColumns: false,
    insertChangesOtherColumns: false,
    conflictReplace: definition?.conflictReplace !== false,
    failKeepsChanges: definition?.conflictFail !== false,
    virtual: t.type === 'shadow' || definition?.kind === 'virtual',
  }
}
