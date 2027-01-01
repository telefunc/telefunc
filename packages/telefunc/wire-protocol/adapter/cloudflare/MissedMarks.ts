export { MissedMarks }

import { getBroadcastConfig } from '../../../node/server/serverConfig.js'
import { integerColumn, textColumn, type SqlStore } from './sqlStorage.js'

/** Marks every server that was connected to an earlier run: this one doesn't know them. */
const EVERY_SERVER = ''

/** Which servers missed a message, on disk: the messages themselves are in the object's memory, so a server that
 *  comes back after the object started again learns from its mark that some are gone. One row per lost connection. */
class MissedMarks {
  private readonly sql: SqlStore
  private readonly startedAt = Date.now()
  /** The marks earlier runs left, by session Durable Object: when it missed a message. */
  private readonly earlier = new Map<string, number>()
  /** Whether the next message marks every server. */
  private marksEvery: boolean

  /** `knowsServers`: some are connected as this run starts, so none was cut off by its start. */
  constructor(sql: SqlStore, { knowsServers }: { knowsServers: boolean }) {
    this.sql = sql
    this.marksEvery = !knowsServers
    sql.exec('CREATE TABLE IF NOT EXISTS telefunc_missed (session TEXT PRIMARY KEY, at INTEGER NOT NULL) WITHOUT ROWID')
    // A server that is away for longer knows by itself that it missed something.
    const until = this.startedAt - 2 * getBroadcastConfig().reconnectTimeout
    sql.exec('DELETE FROM telefunc_missed WHERE at < ? AND session <> ?', until, EVERY_SERVER)
    for (const row of sql.exec('SELECT session, at FROM telefunc_missed').toArray()) {
      this.earlier.set(textColumn(row, 'session'), integerColumn(row, 'at'))
    }
  }

  /** A message goes out that a server cut off by this run's start would miss. */
  messageSent(): void {
    if (!this.marksEvery) return
    this.marksEvery = false
    this.write(EVERY_SERVER, this.startedAt)
  }

  missedBy(session: string): void {
    this.write(session, Date.now())
  }

  /** Whether `session`, which had all until its connection of `since`, missed a message of an earlier run. */
  isMissing(session: string, since: number): boolean {
    const marks = [this.earlier.get(session) ?? 0, this.earlier.get(EVERY_SERVER) ?? 0]
    return Math.max(...marks) > since
  }

  private write(session: string, at: number): void {
    this.sql.exec(
      'INSERT INTO telefunc_missed (session, at) VALUES (?, ?) ON CONFLICT (session) DO UPDATE SET at = excluded.at',
      session,
      at,
    )
  }
}
