export { OpenTurns }

/** Cloudflare lets a request wait for the answers of six connections, and queues the others. */
const OPENING_MAX = 6

/** The connections a Durable Object opens at once, the others after them in order. They
 *  wait here, not in Cloudflare's queue, so that each one's time runs from when it is sent. */
class OpenTurns {
  private opening = 0
  private readonly waiting: (() => void)[] = []

  async run<T>(open: () => Promise<T>): Promise<T> {
    if (this.opening === OPENING_MAX) await new Promise<void>((resolve) => this.waiting.push(resolve))
    else this.opening++
    try {
      return await open()
    } finally {
      const next = this.waiting.shift()
      if (next === undefined) this.opening--
      else next()
    }
  }
}
