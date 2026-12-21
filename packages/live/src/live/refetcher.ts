export { Refetcher, REFETCH_WINDOW }

/** The least time between the starts of two refetches of one value, in ms, when it keeps going stale. */
const REFETCH_WINDOW = 100
/** How long a refetch waits after one couldn't reach the server, in ms: the wait doubles after each failure in a row,
 *  up to `RETRY_MAX_MS`. */
const RETRY_MIN_MS = 500
const RETRY_MAX_MS = 10_000

/**
 * When a client fetches a value again after the server said it went stale: not while a refetch runs, nor less than
 * `window` ms after the last refetch started, or for the first, after the client created the value, nor before the wait
 * after a refetch that couldn't reach the server. Stale signals meanwhile merge into one refetch, which starts once all
 * are over: a value changing a thousand times a second is fetched about ten times a second, and the last change is
 * always fetched.
 */
class Refetcher {
  private readonly refetch: () => Promise<unknown>
  private readonly window: number
  private running = false
  private waiting: ReturnType<typeof setTimeout> | undefined
  private pending = false
  /** When the last refetch started; before the first, when the client created the value. */
  private lastStart = performance.now()
  /** While refetches can't reach the server: when the next one may start, and how long it waited. */
  private retry: { at: number; delay: number } | undefined
  private stopped = false

  constructor(refetch: () => Promise<unknown>, window = REFETCH_WINDOW) {
    this.refetch = refetch
    this.window = window
  }

  /** The value went stale. */
  stale(): void {
    if (this.stopped) return
    if (this.running || this.waiting) {
      this.pending = true
      return
    }
    const wait = Math.max(this.lastStart + this.window, this.retry?.at ?? 0) - performance.now()
    if (wait <= 0) {
      this.start()
      return
    }
    this.waiting = setTimeout(() => {
      this.waiting = undefined
      this.start()
    }, wait)
  }

  /** The running refetch couldn't reach the server: it runs again after a wait. */
  unreachable(): void {
    const delay = this.retry ? Math.min(this.retry.delay * 2, RETRY_MAX_MS) : RETRY_MIN_MS
    this.retry = { at: performance.now() + delay, delay }
    this.pending = true
  }

  /** The server can be reached again: a refetch waiting for it starts once the window allows. */
  reconnected(): void {
    if (!this.retry || this.running) return
    this.retry = undefined
    clearTimeout(this.waiting)
    this.waiting = undefined
    this.stale()
  }

  stop(): void {
    this.stopped = true
    clearTimeout(this.waiting)
  }

  private start(): void {
    this.pending = false
    this.running = true
    this.lastStart = performance.now()
    const retry = this.retry
    // A failure stays unhandled: `refetch` reports its own errors, and a usage error must show.
    void this.refetch().finally(() => {
      this.running = false
      // It reached the server: a failure after it waits the least again.
      if (this.retry === retry) this.retry = undefined
      if (this.pending) this.stale()
    })
  }
}
