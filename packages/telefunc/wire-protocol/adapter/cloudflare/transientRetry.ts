export { CLOUDFLARE_RETRY_WINDOW_MS, TransientRetry, isOverloaded, CallNotSent, CallTimedOut }

/** As Cloudflare's error-handling page shows: 3 attempts, the waits between them drawn as `100 ms × random × 2^n`. */
const TRANSIENT_ATTEMPTS = 3
const TRANSIENT_BACKOFF_BASE_MS = 100
/** Cloudflare's runtime starts none of a call's own retries more than 10 s after the call. A retry of ours starts none
 *  later either, from the first attempt; an overload pause and a lease write's deadline last as long. */
const CLOUDFLARE_RETRY_WINDOW_MS = 10_000

/** A call that was never sent: its caller had stopped wanting it, its deadline had passed, or its target was paused for
 *  the overload that is its `cause`. */
class CallNotSent extends Error {
  readonly reason: 'unwanted' | 'past its deadline' | 'paused'
  constructor(target: string, reason: CallNotSent['reason'], cause?: unknown) {
    super(`A call to the Durable Object '${target}' was not sent: ${reason}`, cause === undefined ? {} : { cause })
    this.reason = reason
  }
}

class CallTimedOut extends Error {
  constructor(target: string) {
    super(`The Durable Object '${target}' didn't answer a call before its deadline`)
  }
}

/** A Durable Object call that is made again where it failed as Cloudflare says to retry, from its first attempt on. */
class TransientRetry {
  private readonly startedAt = Date.now()
  /** When an attempt's call stops being waited for: the window's end. */
  readonly deadline = this.startedAt + CLOUDFLARE_RETRY_WINDOW_MS
  private failures = 0
  private lastError: unknown = undefined
  private expired = false

  /** Makes an attempt's call, where it is made: one that would start past the window isn't, and rejects with the last
   *  failure. */
  attempt<T>(call: () => Promise<T>): Promise<T> {
    if (this.failures === 0 || Date.now() - this.startedAt < CLOUDFLARE_RETRY_WINDOW_MS) return call()
    this.expired = true
    return Promise.reject(this.lastError)
  }

  /** What a first attempt that ends with `error` reports: the overload that kept its call from being sent, or the
   *  failure of the attempt before one sent past its window, else `error`. Read before `delayAfter(error)`. */
  reasonFor(error: unknown): unknown {
    if (!(error instanceof CallNotSent)) return error
    return error.cause ?? this.lastError ?? error
  }

  /** How long to wait before the next attempt after an attempt failed with `error`; `null` where none is made: a failure
   *  Cloudflare marks `.overloaded`, or doesn't mark `.retryable`, the last attempt, or past the window. */
  delayAfter(error: unknown): number | null {
    this.failures++
    this.lastError = error
    if (this.expired || !isRetryable(error) || this.failures >= TRANSIENT_ATTEMPTS) return null
    return TRANSIENT_BACKOFF_BASE_MS * Math.random() * 2 ** (this.failures - 1)
  }
}

/** A failure Cloudflare marks as transient: `.retryable`, unless `.overloaded`, which it says not to retry. */
function isRetryable(error: unknown): boolean {
  if (typeof error !== 'object' || error === null) return false
  return 'retryable' in error && error.retryable === true && !isOverloaded(error)
}

/** A failure Cloudflare marks `.overloaded`, which it says not to retry. */
function isOverloaded(error: unknown): boolean {
  return typeof error === 'object' && error !== null && 'overloaded' in error && error.overloaded === true
}
