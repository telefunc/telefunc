export { PresenceTick }

import { unrefTimer } from 'telefunc/__internal'

/** About 30 times a second: a pointer moves faster than people follow it. */
const ROOM_PRESENCE_INTERVAL_MS = 33

/** Presence's clock: once something is `due()`, `flush` runs, at the end of the current
 *  turn where it last ran an interval ago or more, else once the interval since then is
 *  over. Nothing is armed while nothing is due. */
class PresenceTick {
  private flushedAt = Number.NEGATIVE_INFINITY
  private armed = false
  private timer: ReturnType<typeof setTimeout> | null = null

  constructor(private readonly flush: () => void) {}

  due(): void {
    if (this.armed) return
    this.armed = true
    const wait = this.flushedAt + ROOM_PRESENCE_INTERVAL_MS - Date.now()
    if (wait <= 0) queueMicrotask(this.fire)
    else this.timer = unrefTimer(setTimeout(this.fire, wait))
  }

  /** What was due no longer is. */
  stop(): void {
    this.armed = false
    if (this.timer !== null) clearTimeout(this.timer)
    this.timer = null
  }

  private readonly fire = (): void => {
    if (!this.armed) return
    this.armed = false
    this.timer = null
    this.flushedAt = Date.now()
    this.flush()
  }
}
