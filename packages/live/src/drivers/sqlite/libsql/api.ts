export { isLibsqlFile, isLibsqlServer, isRemote }
export type { Args, BatchStatement, InStatement, Libsql, ResultSet, Row, Transaction }

// The parts of `@libsql/client` used here, so that it stays the app's dependency.
type Args = unknown[] | Record<string, unknown>
type InStatement = string | { sql: string; args?: Args }
type BatchStatement = InStatement | [string, Args?]
type Row = Record<string, unknown> & ArrayLike<unknown>
type ResultSet = {
  columns: string[]
  columnTypes: string[]
  rows: Row[]
  rowsAffected: number
  lastInsertRowid: bigint | undefined
}
type Transaction = {
  execute(statement: InStatement, args?: Args): Promise<ResultSet>
  batch(statements: BatchStatement[]): Promise<ResultSet[]>
  executeMultiple(text: string): Promise<void>
  commit(): Promise<void>
  rollback(): Promise<void>
  close(): void
  readonly closed: boolean
}
type Libsql = {
  execute(statement: InStatement, args?: Args): Promise<ResultSet>
  batch(statements: BatchStatement[], mode?: string): Promise<ResultSet[]>
  migrate(statements: InStatement[]): Promise<ResultSet[]>
  transaction(mode?: string): Promise<Transaction>
  executeMultiple(text: string): Promise<void>
  sync(): Promise<unknown>
  readonly protocol: string
}

function isLibsql(client: object): client is Libsql {
  return 'execute' in client && 'executeMultiple' in client && 'migrate' in client && 'protocol' in client
}

/** Whether a server runs its statements (Turso's, or one of the app's), not this process on a file (an embedded
 *  replica's included) or in memory. */
function isRemote(client: Libsql): boolean {
  return client.protocol !== 'file'
}

function isLibsqlFile(client: object): client is Libsql {
  return isLibsql(client) && !isRemote(client)
}

function isLibsqlServer(client: object): client is Libsql {
  return isLibsql(client) && isRemote(client)
}
