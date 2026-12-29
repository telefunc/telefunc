export { isD1 }
export type { D1, D1Result, D1Session, D1Statement }

// The parts of a D1 binding used here, so that `@cloudflare/workers-types` stays the app's dependency.
type D1Result = { results: unknown[] }
type D1Statement = {
  bind(...values: unknown[]): D1Statement
  first(column?: string): Promise<unknown>
  all(): Promise<D1Result>
  run(): Promise<D1Result>
  raw(options?: { columnNames?: boolean }): Promise<unknown[][]>
}
type D1Session = {
  prepare(text: string): D1Statement
  batch(statements: D1Statement[]): Promise<D1Result[]>
}
type D1 = D1Session & {
  exec(text: string): Promise<unknown>
  withSession?(...args: unknown[]): D1Session
}

function isD1(client: object): client is D1 {
  return 'prepare' in client && 'batch' in client && 'exec' in client && !('transaction' in client)
}
