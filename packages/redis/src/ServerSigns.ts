export { RedisServerSigns }

import { randomUUID } from 'node:crypto'
import { unrefTimer } from 'telefunc/__internal'
import type { ServerSigns } from '@telefunc/room/backend'
import { REDIS_COMMANDS } from './commands.js'
import type { RedisConnection } from './RedisConnection.js'

const ROUND_MS = 3_000
/** Two rounds and a little, so one that came late or was lost doesn't show. */
const RECENT_MS = 7_000
/** Long after every server that asks noticed that it is gone. */
const KEPT_MS = 600_000
/** After an outage of Redis every sign is old: each server has a round to show itself again. */
const ROUNDS_MISSED = 2

type Watched = { missed: number; gone: Set<() => void> }

/** One call per round and server, however many rooms and other servers there are: a server
 *  that runs hosts shows that it is there, and one standing by asks for those that do. */
class RedisServerSigns implements ServerSigns {
  readonly server = randomUUID()
  /** How many runs here show that this server is there. */
  private showing = 0
  private readonly watched = new Map<string, Watched>()
  private timer: ReturnType<typeof setInterval> | null = null

  constructor(private readonly connection: RedisConnection) {}

  async show(): Promise<() => void> {
    this.showing++
    this.update()
    const hide = () => {
      this.showing--
      this.update()
    }
    try {
      if (this.showing === 1) await this.round([])
    } catch (error) {
      hide()
      throw error
    }
    return hide
  }

  watch(server: string, gone: () => void): () => void {
    const watched = this.watched.get(server) ?? { missed: 0, gone: new Set() }
    this.watched.set(server, watched)
    watched.gone.add(gone)
    this.update()
    return () => {
      watched.gone.delete(gone)
      if (watched.gone.size === 0) this.watched.delete(server)
      this.update()
    }
  }

  private update(): void {
    const isNeeded = this.showing > 0 || this.watched.size > 0
    if (isNeeded && this.timer === null) {
      this.timer = unrefTimer(setInterval(() => void this.tick(), ROUND_MS))
    } else if (!isNeeded && this.timer !== null) {
      clearInterval(this.timer)
      this.timer = null
    }
  }

  private async tick(): Promise<void> {
    try {
      await this.round([...this.watched])
    } catch {
      // It tells nothing of the other servers, and the next round asks again.
    }
  }

  private async round(asked: [server: string, watched: Watched][]): Promise<void> {
    const servers = asked.map(([server]) => server)
    let own: string | null = null
    if (this.showing > 0) own = this.server
    const signs = { own, recentMs: RECENT_MS, keptMs: KEPT_MS, servers }
    const shown = await this.connection.run(REDIS_COMMANDS.serverSigns, signs)
    for (const [i, [, watched]] of asked.entries()) {
      watched.missed++
      if (shown[i]) watched.missed = 0
      if (watched.missed < ROUNDS_MISSED) continue
      for (const gone of [...watched.gone]) gone()
    }
  }
}
