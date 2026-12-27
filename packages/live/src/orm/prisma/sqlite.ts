export { livePrisma }
export type { LivePrisma }
// Declaration files name a read's type from the entry it came through.
export type { Live } from '../../live/live.js'
export type { LiveResult } from '../../engine/liveQuery.js'

import type { AsyncIterableResult } from '@prisma/orm-sqlite/components/runtime'
import type * as Sql from '@prisma/orm-sqlite/family-runtime'
import type * as Prisma from '@prisma/orm-sqlite/orm-client'
import type { ExtractCodecTypes } from '@prisma/orm-sqlite/family-contract/types'
import { assertUsage } from '../../util/assert.js'
import { liveDatabaseOfFile } from '../../drivers/sqlite/nodeSqlite.js'
import type { LiveOptions } from '../../engine/liveDatabase.js'
import {
  withLiveReads,
  type ConditionArgs,
  type LivePrepared,
  type PrismaClient,
  type SelectedRow,
  type VariantRow,
  type WithLiveReads,
} from './live.js'

declare module './live.js' {
  interface PrismaTypes<C, Arg> {
    sqlite: {
      hasRow: Prisma.HasRow
      whole: Prisma.HasNoVariant
      many: Prisma.HasRow & Prisma.HasTypeState<{ readonly hasWhere: boolean; readonly uniqueFilter?: never }>
      row: C extends Prisma.HasRow ? Prisma.CollectionRowOf<C> : never
      where: C extends CollectionOf<infer Contract, infer Model>
        ?
            | Prisma.ShorthandWhereFilter<Contract, NamespaceOf<C, Contract>, Model, StateOf<C>['variantValue']>
            | ((...args: ConditionArgs<C>) => Prisma.WhereCallbackResult<Contract>)
        : never
      aggregates: Prisma.AggregateSpec
      aggregated: Arg extends Prisma.AggregateSpec ? Prisma.AggregateResult<Arg> : never
      // Spelled out because a generic method's result can't be read off its type for given arguments.
      select: C extends CollectionOf<infer Contract, infer Model>
        ? Prisma.Collection<Contract, Model, SelectedRow<C, Arg, 'sqlite'>, StateOf<C>>
        : never
      variant: C extends CollectionOf<infer Contract, infer Model>
        ? Prisma.Collection<
            Contract,
            Model,
            VariantRow<C, Contract, StateOf<C>['nsId'], Arg, 'sqlite'>,
            Omit<StateOf<C>, 'variantValue'> & { readonly variantValue: Arg & string }
          >
        : never
      groupBy: C extends { groupBy(...fields: any[]): infer Groups }
        ? Groups extends Prisma.GroupedCollection<
            infer Contract,
            infer Model,
            infer Fields,
            infer Namespace,
            infer Ordered,
            infer Variant
          >
          ? Prisma.GroupedCollection<Contract, Model, Extract<Arg, Fields>, Namespace, Ordered, Variant>
          : never
        : never
      rows: AsyncIterableResult<Arg>
      prepare: C extends AnyContract ? LivePrepare<C> : unknown
    }
  }
}
interface LivePrepare<Contract extends AnyContract> {
  prepare<
    D extends Sql.Declaration<Codecs>,
    Q extends ReturnType<Parameters<Prisma.PrepareMember<Contract>['prepare']>[1]>,
    Codecs extends ExtractCodecTypes<Contract> = ExtractCodecTypes<Contract>,
  >(
    declaration: D,
    callback: (params: Sql.BindSiteParams<D>) => Q,
  ): Promise<LivePrepared<Prisma.PreparedFrom<Sql.ParamsFromDeclaration<D, Codecs>, Q>>>
}
type AnyContract = Parameters<typeof Prisma.checkCollectionClasses>[0]
interface CollectionOf<Contract extends AnyContract, Model extends string> extends Prisma.HasRow, Prisma.HasTypeState {
  ctx: Prisma.CollectionContext<Contract>
  modelName: Model
}
type StateOf<C extends Prisma.HasTypeState> = Prisma.CollectionTypeStateOf<C>
type NamespaceOf<C extends Prisma.HasTypeState, Contract extends AnyContract> = StateOf<C>['nsId'] &
  keyof Contract['domain']['namespaces'] &
  string

/** The client `livePrisma()` returns: the same, with `.live()` at the end of its reads, its transactions' too. */
type LivePrisma<TDb extends PrismaClient> = WithLiveReads<TDb, TDb['contract'], 'sqlite'>

/**
 * Lets a collection read of `db` end with `.live()`: the client fetches it again when a committed write changes what
 * it read. Writes, and reads without `.live()`, run as before. Prisma opens its own connections to the database file:
 * pass the file's path.
 *
 * ```ts
 * export const db = livePrisma(sqlite({ contract, path: './app.db' }), './app.db')
 * // in a telefunction
 * return db.orm.Todo.where({ userId }).all().live() // Promise<Live<Todo[]>>
 * ```
 */
function livePrisma<TDb extends PrismaClient>(db: TDb, path: string, options?: LiveOptions): LivePrisma<TDb>
function livePrisma(db: PrismaClient, path: string, options: LiveOptions = {}): object {
  assertUsage(
    typeof path === 'string',
    "livePrisma(db, path) takes the path given to sqlite({ contract, path }). On Postgres, import livePrisma from '@telefunc/live/prisma/postgres'.",
  )
  liveDatabaseOfFile(path, options)
  withLiveReads(db)
  return db
}
