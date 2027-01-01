export type { AppClient, Pool }

// The public type also accepts a postgres.js 3 client when built with 4's types.
type Sql = { unsafe: (...args: never[]) => unknown; options: object }
type Pool = { totalCount: number; connect: (...args: never[]) => unknown; options: object }
type AppClient = Pool | Sql
