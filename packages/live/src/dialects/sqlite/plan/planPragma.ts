export { planPragma, READING_PRAGMAS }

import type { Plan } from '../../../engine/plan.js'
import { nameOf, tokensOf } from '../tokens.js'

/** Pragmas whose argument names what they read. */
const READING_PRAGMAS = new Set([
  'table_info',
  'table_xinfo',
  'table_list',
  'index_list',
  'index_info',
  'index_xinfo',
  'foreign_key_list',
  'foreign_key_check',
])

/** Pragmas that set how a connection runs or tidy its file, changing no row and no statement's meaning; `foreign_keys`
 *  too, turned on: every row a key's action changes is in the change log, and without one the catalog knows every key's
 *  actions. */
const HARMLESS_PRAGMAS = new Set([
  'analysis_limit',
  'auto_vacuum',
  'busy_timeout',
  'cache_size',
  'incremental_vacuum',
  'journal_mode',
  'journal_size_limit',
  'mmap_size',
  'optimize',
  'synchronous',
  'wal_autocheckpoint',
  'wal_checkpoint',
])

const ON = new Set(['on', 'true', 'yes', '1'])

/** A pragma's argument: none, `= value` or `(value)`. */
const PRAGMA_ARGUMENT = /^(?:=([^;]+)|\(([^;]+)\))?$/

/** A single `PRAGMA` statement, read from its tokens: the parser takes some of SQLite's spellings only (not
 *  `foreign_keys = ON`, nor `table_info(t)`). `undefined` for other text. */
function planPragma(text: string): Plan | undefined {
  const tokens = tokensOf(text).map((t) => t.word ?? t.text)
  if (tokens[0] !== 'pragma') return undefined
  if (tokens.at(-1) === ';') tokens.pop()
  tokens.shift()
  // `main.table_info`: its schema.
  if (tokens[1] === '.') tokens.splice(0, 2)
  const [rawName, ...rest] = tokens
  const name = rawName && nameOf(rawName)
  const argument = PRAGMA_ARGUMENT.exec(rest.join(''))
  if (!name || !argument) return undefined
  const [, assigned, called] = argument
  const value = assigned ?? called
  // Without a value, a pragma changes no row and no setting.
  if (value === undefined || HARMLESS_PRAGMAS.has(name)) return { kind: 'none' }
  if (called !== undefined && READING_PRAGMAS.has(name)) return { kind: 'none' }
  if (name === 'foreign_keys' && ON.has(value)) return { kind: 'none' }
  if (name === 'temp_store') return { kind: 'tempDropped' }
  return { kind: 'unknownWrite', tables: 'all', schemaChange: true }
}
