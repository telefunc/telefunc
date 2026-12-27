export { withLiveReads }
export type { ConditionArgs, LivePrepared, PrismaClient, PrismaTypes, SelectedRow, VariantRow, WithLiveReads }

import { assert, assertUsage } from '../../util/assert.js'
import type { Live } from '../../live/live.js'
import { readLive } from '../../engine/liveQuery.js'
import { addLiveMethods, type Method } from '../addLiveMethods.js'

const WRAPPER = 'livePrisma()'

/** Prisma's types, by target: the entry of each target (`prismaPostgres.ts`, `prismaSqlite.ts`) adds its own, from the Prisma
 *  package of that target, the only one its app installs. Each installed copy of Prisma has symbols of its own. For a
 *  collection `C`: `hasRow`, what every collection is, `whole`, one that isn't narrowed to a variant, and `many`, one
 *  that isn't narrowed to a row by `whereUnique()`; `row`, its rows; `where`, what filters them; `select`, what
 *  `C.select(...Arg)` returns, `variant`, `C.variant(Arg)`, and `groupBy`, `C.groupBy(...Arg)`; `aggregates`, what
 *  `aggregate()` computes, and `aggregated`, the result of the aggregates `Arg`. `rows` is what a query of rows
 *  `Arg` returns, and `prepare`, for a contract `C`, the client's `prepare()` whose statements have `live()`. */
interface PrismaTypes<C, Arg> {}
type Types<C, Arg, Target> = Target extends keyof PrismaTypes<C, Arg> ? PrismaTypes<C, Arg>[Target] : never
type HasRow<Target> = Types<unknown, unknown, Target>['hasRow']
type Whole<Target> = Types<unknown, unknown, Target>['whole']
type AggregateSpec<Target> = Types<unknown, unknown, Target>['aggregates']
type Many<Target> = Types<unknown, unknown, Target>['many']
type RowOf<C, Target> = Types<C, unknown, Target>['row']

type ArgsOf<C, Name extends string> = C extends { [K in Name]: (...args: infer Args) => unknown } ? Args : never
type ResultOf<C, Name extends string> = C extends { [K in Name]: (...args: any[]) => infer Result } ? Result : never
/** What `C.aggregate()` takes: the function choosing the aggregates, and the call's options. */
type AggregateArgs<C, Spec> = ArgsOf<C, 'aggregate'> extends [
  fn: infer Choose extends Method,
  ...options: infer Options,
]
  ? [fn: (...args: Parameters<Choose>) => Spec, ...options: Options]
  : never

/** What reads the one row `whereUnique()` finds, with `live` in front: `todo.live.first()`. */
interface LiveFirst<C, Target> {
  /** The first row, as `first()` gives it, live. */
  first<Given extends object>(...args: FirstArgs<C, Given, Target>): Promise<Live<RowOf<C, Target> | null>>
  /** The first row, as `firstOrThrow()` gives it, live. */
  firstOrThrow<Given extends object>(...args: FirstArgs<C, Given, Target>): Promise<Live<RowOf<C, Target>>>
}
/** `todos.live()`, and the other methods running a read with `live` in front: `todos.live.first()`. */
interface LiveRead<C, Target> extends LiveFirst<C, Target> {
  /** Runs the query like `all()` does, and also makes its result live: the client fetches it again when a committed
   *  write changes what it read. */
  (...options: ArgsOf<C, 'all'>): Promise<Live<RowOf<C, Target>[]>>
  /** The aggregates, as `aggregate()` gives them, live. */
  aggregate<Spec extends AggregateSpec<Target>>(
    ...args: AggregateArgs<C, Spec>
  ): Promise<Live<Types<C, Spec, Target>['aggregated']>>
}
type FirstArgs<C, Given, Target> =
  | []
  | [filter: CheckedFilter<Given, Types<C, unknown, Target>['where']>, ...options: ArgsOf<C, 'all'>]
  | [filter: undefined, ...options: Required<ArgsOf<C, 'all'>>]
/** `Filter`, unless a field of the one given may be `undefined`, as `first()` refuses it. The last branch, never taken, is
 *  what infers `Given`. */
type CheckedFilter<Given, Filter> = [Given] extends [object]
  ? undefined extends ValueOf<Given>
    ? 'a value of this filter may be undefined: check it before the query'
    : Filter
  : Given
/** An optional field may be left out: it counts without its `undefined`. */
type ValueOf<T> = T extends unknown ? Required<T>[keyof T] : never
interface HasLiveRead<Target> {
  readonly live: this extends Many<Target> ? LiveRead<this, Target> : LiveFirst<this, Target>
}

// Prisma exports its collection class's type as an alias, so it can't take a member, and an interface the class
// implements can't either: a class's type doesn't get what is merged into such an interface. `livePrisma()` gives each
// model's collection `live`; the steps that return the collection they're called on (`where()`, `limit()`,
// `include()`, …) keep it, and those that return a new collection type are retyped to keep it too.

type PrismaClient = Queries & {
  orm: object
  contract: { roots: Record<string, { model: string; namespace: string }> }
}
/** What a client and its transactions run queries with. */
type Queries = Record<'query' | 'prepare' | 'transaction', Method>

/** `T`, a client of `Contract` or a transaction of it, with `.live()` at the end of its reads. `T` comes last: the first
 *  overload that matches is used. */
type WithLiveReads<T, Contract, Target> = LiveQueries<T, Contract, Target> & {
  readonly orm: LiveOrm<T extends { orm: infer Orm } ? Orm : never, Target>
} & (T extends { transaction(run: (tx: infer Tx) => PromiseLike<any>, ...options: infer Options): Promise<any> }
    ? {
        transaction<R>(
          run: (tx: WithLiveReads<Tx, Contract, Target>) => PromiseLike<R>,
          ...options: Options
        ): Promise<R>
      }
    : {}) &
  T
/** What runs a query built with `db.sql` or `db.raw`. */
type LiveQueries<T, Contract, Target> = {
  query<Row>(
    plan: ArgsOf<T, 'query'>[0] & { readonly _row?: Row },
    options?: ArgsOf<T, 'query'>[1],
  ): Types<T, Row, Target>['rows'] & {
    /** Runs the query, and also makes its rows live: the client fetches them again when a committed write changes what
     *  it read. */
    live(): Promise<Live<Row[]>>
  }
} & Types<Contract, unknown, Target>['prepare']
/** A prepared statement `S`, with `live()`: `S.query()`, live. */
type LivePrepared<S> = S extends { query(...args: infer Args): infer Result }
  ? S & {
      /** Runs the statement like `query()` does, and also makes its result live: the client fetches it again when a
       *  committed write changes what it read. */
      live(...args: Args): Promise<Live<Awaited<Result>>>
    }
  : S
/** `db.orm`: by namespace on Postgres, the models themselves on SQLite. */
type LiveOrm<Orm, Target> = {
  [K in keyof Orm]: Orm[K] extends HasRow<Target> ? LiveCollection<Orm[K], Target> : LiveModels<Orm[K], Target>
}
type LiveModels<Models, Target> = Models extends Method
  ? Models
  : {
      [Model in keyof Models]: Models[Model] extends HasRow<Target>
        ? LiveCollection<Models[Model], Target>
        : Models[Model]
    }

/** A collection whose steps keep `live`. */
type LiveCollection<C, Target> = {
  // Before `C` so its overloads match first; intersecting `C` whole (not `Omit<C, 'select'>`) keeps `C`'s class
  // identity so `all()`/`first()` after `include()` keep their included relation types.
  select<Self extends HasRow<Target>, Fields extends ArgsOf<C, 'select'>>(
    this: Self,
    ...fields: Fields
  ): LiveCollection<Types<Self, Fields[number], Target>['select'], Target>
  variant<Self extends HasRow<Target> & Whole<Target>, Value extends ArgsOf<C, 'variant'>[0]>(
    this: Self,
    value: Value,
  ): LiveCollection<Types<Self, Value, Target>['variant'], Target>
  groupBy<Self extends Many<Target>, Fields extends ArgsOf<C, 'groupBy'>>(
    this: Self,
    ...fields: Fields
  ): LiveGroups<Types<Self, Fields, Target>['groupBy'], Fields[number] & string, Target>
} & C &
  HasLiveRead<Target>

/** `groupBy()`'s collection, grouping by `Field`, whose steps keep `live`. */
type LiveGroups<C, Field extends string, Target> = {
  [Step in 'having' | 'orderBy' | 'limit' | 'offset']: (
    ...args: ArgsOf<C, Step>
  ) => LiveGroups<ResultOf<C, Step>, Field, Target>
} & C & {
    readonly live: {
      /** A row of aggregates for each group, as `aggregate()` gives them, live. */
      aggregate<Spec extends AggregateSpec<Target>>(
        ...args: AggregateArgs<C, Spec>
      ): Promise<Live<SimplifyDeep<GroupKeys<C, Field> & Types<C, Spec, Target>['aggregated']>[]>>
    }
  }
type GroupKeys<C, Field extends string> = Awaited<ResultOf<C, 'aggregate'>> extends (infer Row)[]
  ? Pick<Row, Field & keyof Row>
  : never

/** The rows of `C` with only `Field` of its model's fields: their included relations stay. */
type SelectedRow<C, Field, Target> = SimplifyDeep<
  // A selection replaces the one before it: the fields come from the model's own.
  Pick<RowOf<ResultOf<C, 'select'>, Target>, Field & keyof RowOf<ResultOf<C, 'select'>, Target>> &
    Omit<RowOf<C, Target>, ArgsOf<C, 'select'>[number] & string>
>
/** The rows of `C` that are the variant `Value` of its model. */
type VariantRow<C, Contract, Namespace, Value, Target> = RowOf<C, Target> extends infer Row
  ? DiscriminatorOf<Contract, Namespace, C> extends infer Discriminator extends string
    ? [Extract<Row, { readonly [K in Discriminator]: Value }>] extends [never]
      ? { [K in keyof Row]: K extends Discriminator ? Value : Row[K] }
      : Extract<Row, { readonly [K in Discriminator]: Value }>
    : never
  : never
/** The field telling the variants of the model of `C` apart. */
type DiscriminatorOf<Contract, Namespace, C> = Contract extends { domain: { namespaces: infer Namespaces } }
  ? Namespaces[Namespace & keyof Namespaces] extends { models: infer Models }
    ? C extends { modelName: infer Model extends keyof Models }
      ? Models[Model] extends { discriminator: { field: infer Field extends string } }
        ? Field
        : never
      : never
    : never
  : never
/** What the function filtering the rows of `C` is called with. */
type ConditionArgs<C> = Parameters<Extract<ArgsOf<C, 'orderBy'>[0], Method>>
/** Prisma's own, which its packages don't export. */
type SimplifyDeep<T> = T extends readonly (infer Element)[]
  ? T extends unknown[]
    ? SimplifyDeep<Element>[]
    : readonly SimplifyDeep<Element>[]
  : T extends string | number | boolean | bigint | symbol | Date | RegExp | Uint8Array | ((...args: never[]) => unknown)
    ? T
    : T extends object
      ? { [K in keyof T]: SimplifyDeep<T[K]> }
      : T

/** Gives the reads of `db` `live`. */
function withLiveReads(db: PrismaClient): void {
  addLiveQueries(db)
  const [root] = Object.values(db.contract.roots)
  assertUsage(root, 'livePrisma() needs a contract with at least one model.')
  const orm = db.orm as Record<string, Record<string, object>>
  // On SQLite, `db.orm` holds the models themselves.
  const models = orm[root.namespace] ?? orm
  const model = models[root.model] as { groupBy(): object } | undefined
  assert(model)
  // An app's own collection class extends Prisma's, which every model's collection inherits from.
  let collection = Object.getPrototypeOf(model)
  while (Object.getPrototypeOf(collection) !== Object.prototype) collection = Object.getPrototypeOf(collection)
  addLiveMethods(collection, WRAPPER, ['first', 'firstOrThrow', 'aggregate'], 'all')
  addLiveMethods(Object.getPrototypeOf(model.groupBy()), WRAPPER, ['aggregate'])
}

/** Gives the queries, prepared statements and transactions of `db` `live`: each call returns an object of its own. */
function addLiveQueries(db: Queries): void {
  const { query, prepare, transaction } = db
  Object.assign(db, {
    query(...args) {
      const run = () => query.apply(db, args)
      return Object.assign(run(), { live: () => readLive(async () => await run(), WRAPPER) })
    },
    async prepare(...args) {
      const statement = await prepare.apply(db, args)
      // A write's has `execute()` alone.
      if (!statement.query) return statement
      // Bound: it may be a method of the statement's class, which spreading leaves out.
      const query = (...args: unknown[]) => statement.query(...args)
      const live = (...args: unknown[]) => readLive(async () => await query(...args), WRAPPER)
      return Object.freeze({ ...statement, query, live })
    },
    transaction(run: Method, ...options) {
      const runLive = (tx: Queries) => {
        addLiveQueries(tx)
        return run(tx)
      }
      return transaction.call(db, runLive, ...options)
    },
  } satisfies Queries)
}
