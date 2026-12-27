export { isShareable, parsedFor, rowFormOf }
export type { SharedPgResult }

import { processWide } from '../../../util/processWide.js'
import { isPgPool, type PgClient, type PgPool, type PgQueryConfig, type PgResult, type PgResultClass } from './pg.js'

/** A read's result for the identical reads that joined it: its values as text, and the type parsers of the client it
 *  ran on, for the callers that don't bring their own. */
type SharedPgResult = { result: PgResult; types: unknown }

/** The pools and the clients of no pool captured, numbered (`rowFormOf()`). */
const owners = processWide('pgOwners', () => ({ numbers: new WeakMap<object, number>(), count: 0 }))

/** How the reads of a pool, or of a client of no pool, return rows. Each parses values its own way (`types`,
 *  `setTypeParser()` on its clients): a read shares the text values of its result only with reads of the same one,
 *  which each parse them with the leading client's parsers (`parsedFor()`). `undefined` for those of `pg.native`: libpq
 *  gives values parsed already. */
function rowFormOf(owner: PgPool | PgClient): string | undefined {
  const client = clientOf(owner)
  if (client && !client.getStartupConf) return undefined
  let number = owners.numbers.get(owner)
  if (number === undefined) owners.numbers.set(owner, (number = owners.count++))
  return `pg:${number}`
}

/** What a client of `owner` has: a pool's, its class's methods. */
function clientOf(owner: PgPool | PgClient): PgClient | undefined {
  if (isPgPool(owner)) return owner.Client?.prototype
  return owner
}

/** Whether a query asks for nothing but its rows, in a form `parsedFor()` reproduces: not binary values, say. */
function isShareable(config: PgQueryConfig): boolean {
  const known = ['text', 'values', 'name', 'rowMode', 'types']
  return Object.keys(config).every((key) => known.includes(key))
}

/** A shared read's result as `config` asks for it: parsed by `pg`'s own `Result`, as the caller's query would have. */
function parsedFor({ result, types }: SharedPgResult, config: PgQueryConfig): PgResult {
  const Result = result.constructor as PgResultClass
  const own = new Result(config.rowMode, config.types ?? types)
  own.addFields(result.fields)
  for (const row of result.rows as unknown[][]) own.addRow(own.parseRow(row))
  return Object.assign(own, { command: result.command, rowCount: result.rowCount, oid: result.oid })
}
