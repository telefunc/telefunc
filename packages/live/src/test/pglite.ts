import { PGlite, type PGliteOptions } from '@electric-sql/pglite'
import { PGLiteSocketServer } from '@electric-sql/pglite-socket'

// Booting a PGlite runs initdb, most of the second a `new PGlite()` takes: a spec file boots one as it imports this
// module, before its tests run, and each test starts its own from that one's data.
const empty = await dataOfEmpty()

/** A new empty PGlite, as `new PGlite(options)` gives one. */
export async function emptyPGlite(options: Pick<PGliteOptions, 'extensions'> = {}): Promise<PGlite> {
  const pglite = new PGlite({ ...options, loadDataDir: empty })
  await pglite.waitReady
  return pglite
}

/** A new PGlite holding what `setup` creates, served at `url` to the drivers that connect to a Postgres server. */
export async function servedPGlite(
  setup: string,
  { maxConnections = 1 } = {},
): Promise<{ pglite: PGlite; url: string; stop: () => Promise<void> }> {
  const pglite = await emptyPGlite()
  await pglite.exec(setup)
  const server = new PGLiteSocketServer({ db: pglite, port: 0, maxConnections })
  await server.start()
  const stop = async () => {
    await server.stop()
    await pglite.close()
  }
  // The next database can get the same port. Give its clients a distinct target so they load its own catalog.
  const url = `postgres://postgres@${server.getServerConn()}/postgres?application_name=${crypto.randomUUID()}`
  return { pglite, url, stop }
}

async function dataOfEmpty(): Promise<File | Blob> {
  const pglite = new PGlite()
  // Before it's ready, a dump never settles.
  await pglite.waitReady
  const data = await pglite.dumpDataDir('none')
  await pglite.close()
  return data
}
