export {
  CLOUDFLARE_RETRY_WINDOW_MS,
  TransientRetry,
  isOverloaded,
  isAnswer,
  isAway,
  contextEnded,
  notConnected,
  carriedError,
  restoredError,
  CallNotSent,
  CallTimedOut,
}
export type { CarriedError }

import { hasProp } from '../../../utils/hasProp.js'

/** As Cloudflare's error-handling page shows: 3 attempts, the waits between
 *  them drawn as `100 ms × random × 2^n`. */
const LONGEST_PAUSE_MS = 200
const TRANSIENT_BACKOFF_MS = [100, LONGEST_PAUSE_MS]
// An RPC retry window and an overload pause both last ten seconds.
const CLOUDFLARE_RETRY_WINDOW_MS = 10_000

/** The properties Workers RPC marks an error it threw across with, which a copy of the
 *  error returned across it loses. */
type ErrorMarks = {
  remote?: boolean
  retryable?: boolean
  overloaded?: boolean
  durableObjectReset?: boolean
  durableObjectId?: string
}
/** An error, as it was caught, to be returned across Workers RPC: its marks travel beside
 *  it, and `restoredError()` puts them back on it where the loss is thrown. */
type CarriedError = { error: unknown; marks: ErrorMarks }

/** A call that was never sent: its caller had stopped wanting it, its deadline had
 *  passed, its target was paused for overload, or the connection never opened. */
class CallNotSent extends Error {
  readonly reason: 'unwanted' | 'past its deadline' | 'paused' | 'not connected'
  constructor(target: string, reason: CallNotSent['reason'], cause?: unknown) {
    const message = `A call to the Durable Object '${target}' was not sent: ${reason}`
    if (cause === undefined) super(message, {})
    else super(message, { cause })
    this.reason = reason
  }
}

class CallTimedOut extends Error {
  constructor(target: string) {
    super(`The Durable Object '${target}' didn't answer a call before its deadline`)
  }
}

/** A Durable Object call that is made again where it failed as Cloudflare says
 *  to retry, from its first attempt on. */
class TransientRetry {
  /** When an attempt's call stops being waited for: the window's end. */
  readonly deadline = Date.now() + CLOUDFLARE_RETRY_WINDOW_MS
  private failures = 0
  private lastError: unknown = undefined
  private expired = false

  constructor(private readonly stillStarting?: () => boolean) {}

  // A room waiting for a new subscription has its own deadline.
  attempt<T>(call: () => Promise<T>): Promise<T> {
    if (this.failures === 0 || Date.now() < this.deadline || this.stillStarting?.()) {
      return call()
    }
    this.expired = true
    return Promise.reject(this.lastError)
  }

  /** What a first attempt that ends with `error` reports: the overload that kept its call
   *  from being sent, or the failure of the attempt before one sent past its window, else
   *  `error`. Read before `delayAfter(error)`. */
  reasonFor(error: unknown): unknown {
    if (!(error instanceof CallNotSent)) return error
    return error.cause ?? this.lastError ?? error
  }

  /** How long to wait before the next attempt after an attempt failed with `error`;
   *  `null` where none is made: a failure Cloudflare marks `.overloaded`, or doesn't mark
   *  `.retryable`, the last attempt, or past the window. */
  delayAfter(error: unknown): number | null {
    this.failures++
    this.lastError = error
    if (this.expired || !isRetryable(error)) return null
    const pause = TRANSIENT_BACKOFF_MS[this.failures - 1]
    if (pause !== undefined) return pause * Math.random()
    if (this.stillStarting?.()) return LONGEST_PAUSE_MS
    return null
  }
}

/** A failure Cloudflare marks as transient: `.retryable`, unless
 *  `.overloaded`, which it says not to retry. */
function isRetryable(error: unknown): boolean {
  return hasProp(error, 'retryable', 'boolean') && error.retryable && !isOverloaded(error)
}

/** A failure Cloudflare marks `.overloaded`, which it says not to retry. */
function isOverloaded(error: unknown): boolean {
  return hasProp(error, 'overloaded', 'boolean') && error.overloaded
}

// workerd refuses a callback before entering its object when that object's context is gone.
function contextEnded(error: unknown): boolean {
  const message = 'The execution context which hosts this callback is no longer running.'
  return error instanceof Error && error.message === message && !('remote' in error && error.remote)
}

function notConnected(target: string, error: unknown): unknown {
  if (isAway(error)) return new CallNotSent(target, 'not connected', error)
  return error
}

/** Whether a call failed as its object was away: it started again, can't be reached or doesn't answer. */
function isAway(error: unknown): boolean {
  if (contextEnded(error) || isRetryable(error) || isOverloaded(error) || error instanceof CallTimedOut) return true
  return hasProp(error, 'durableObjectReset', 'boolean') && error.durableObjectReset
}

/** Whether the object itself threw `error`: then it ran the call, once. */
function isAnswer(error: unknown): boolean {
  return (
    hasProp(error, 'remote', 'boolean') && error.remote && !(hasProp(error, 'retryable', 'boolean') && error.retryable)
  )
}

function carriedError(error: unknown): CarriedError {
  const marks: ErrorMarks = {}
  if (hasProp(error, 'remote', 'boolean')) marks.remote = error.remote
  if (hasProp(error, 'retryable', 'boolean')) marks.retryable = error.retryable
  if (hasProp(error, 'overloaded', 'boolean')) marks.overloaded = error.overloaded
  if (hasProp(error, 'durableObjectReset', 'boolean')) marks.durableObjectReset = error.durableObjectReset
  if (hasProp(error, 'durableObjectId', 'string')) marks.durableObjectId = error.durableObjectId
  return { error, marks }
}

/** The error `carried` holds, with the marks a return across Workers RPC took off it put back. */
function restoredError({ error, marks }: CarriedError): unknown {
  if (error instanceof Error) return Object.assign(error, marks)
  return error
}
