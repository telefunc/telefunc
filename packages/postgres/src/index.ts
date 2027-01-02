export { installPostgres }

import { installBackend } from 'telefunc/__internal'
import type { AppClient } from './AppClient.js'
import { clients } from './clients.js'
import { Connection } from './Connection.js'
import { PostgresBackend } from './PostgresBackend.js'

/** Installs the Postgres backend using a pg.Pool or postgres.js client with a direct database address. */
function installPostgres(app: AppClient): void {
  const database = clients(app)
  installBackend(() => new PostgresBackend(new Connection(database)), ['postgres', database.key])
}
