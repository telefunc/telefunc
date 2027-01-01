export type { AppClient, Pool }

type Sql = { unsafe: (...args: never[]) => unknown; options: object }
type Pool = { totalCount: number; connect: (...args: never[]) => unknown; options: object }
type AppClient = Pool | Sql
