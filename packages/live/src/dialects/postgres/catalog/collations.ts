export { ownCollation, columnCollation }

import type { Collation } from '../../../core/collation.js'
import type { CatalogRow } from './query.js'

/** The database's own collation. */
function ownCollation(database: CatalogRow): Collation {
  const { provider, collate, locale, lowerI } = database
  const orderable = provider === 'b' || (provider === 'c' && C_LOCALES.has(collate))
  let casing = casingOf(locale, provider, database)
  if (lowerI === 'ı') casing = 'tr'
  return { source: 'default', orderable, deterministic: true, casing }
}

/** A column's, given its `provider` (`d`: the database's own collation) and `locale`. */
function columnCollation(
  { provider, locale, deterministic }: { provider: string | null; locale: string | null; deterministic: boolean },
  database: CatalogRow,
): Collation {
  if (provider === 'd') return { ...ownCollation(database), deterministic }
  const orderable = provider === 'b' || C_LOCALES.has(locale ?? '')
  return { source: 'implicit', orderable, deterministic, casing: casingOf(locale ?? '', provider, database) }
}

/** The locales that order texts by their bytes, and change the case of ASCII letters only. */
const C_LOCALES = new Set(['C', 'POSIX'])

/** Those in which the lower case of `I` is `ı`: Turkish and Azerbaijani, and those glibc and Windows derive from them. */
const TURKISH = /^(az|crh|ku|tr|tt|turkish)/i

const LITHUANIAN = /^lt/i

/** `Collation.casing` of a locale. */
function casingOf(locale: string, provider: string | null, { encoding }: CatalogRow): Collation['casing'] {
  if (C_LOCALES.has(locale)) return 'ascii'
  // Other encodings change each byte's case.
  if (encoding !== 'UTF8') return undefined
  const isIcu = provider === 'i'
  // Not every C library has them.
  if (TURKISH.test(locale) && !isIcu) return undefined
  if (TURKISH.test(locale)) return 'tr'
  if (LITHUANIAN.test(locale) && isIcu) return 'lt'
  return 'en'
}
