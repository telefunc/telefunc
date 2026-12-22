export { OrderedStubs, CallNotSent, CallTimedOut, CLOUDFLARE_RETRY_WINDOW_MS, isOverloaded }
export type { CallOptions, Invoke, StubCall }

import { createDeferred, type Deferred } from '../../../utils/createDeferred.js'
import { hasProp } from '../../../utils/hasProp.js'
import { markHandled } from '../../../utils/markHandled.js'

/** Cloudflare's runtime starts none of a call's own retries more than 10 s after the
 *  call. A retry of ours starts none later either, from the first attempt; an overload
 *  pause and a lease write's deadline last as long. */
const CLOUDFLARE_RETRY_WINDOW_MS = 10_000

/** A failure Cloudflare marks `.overloaded`, which it says not to retry. */
function isOverloaded(error: unknown): boolean {
  return hasProp(error, 'overloaded', 'boolean') && error.overloaded
}

type Line<Stub> = {
  readonly stub: Stub
  /** What the line's next call waits for before it is sent: the failed
   *  line's calls settling, where this line replaced one, or the sending of
   *  a call that waited for its invoke. */
  tail: Tail | null
  readonly idle: Deferred<void>
  calls: number
  failed: boolean
}

/** Gone from its line once every call that waits for it was sent, or never had to be. */
type Tail = { readonly done: Promise<void>; waiting: number }

type Invoke<Stub, T> = (stub: Stub) => Promise<T>

/** A call to `target`, through a stub `open()` makes where its line has none. An
 *  `invoke` that is still to come keeps the call's place: the calls made after
 *  it wait until it is sent, or isn't. */
type StubCall<Stub, T> = {
  target: string
  open: () => Stub
  invoke: Invoke<Stub, T> | Promise<Invoke<Stub, T>>
  options?: CallOptions
}

type CallOptions = {
  /** Checked when the call would be sent: one no longer wanted isn't. */
  wanted?: () => boolean
  /** When its caller stops waiting, wherever the call stands: one not sent by then never
   *  is, and one sent keeps its place in its line until its target answers it. */
  deadline?: number
  /** Not sent while its target is paused after an overloaded answer. */
  paused?: boolean
}

/** A call that was never sent: its caller had stopped wanting it, its deadline had
 *  passed, or its target was paused for the overload that is its `cause`. */
class CallNotSent extends Error {
  readonly reason: 'unwanted' | 'past its deadline' | 'paused'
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

/** One Durable Object's calls to others. Calls to one target share a stub while any is in
 *  flight: Cloudflare delivers RPC calls through one stub in call order, and calls
 *  through different stubs in no order. A stub that rejected may be broken, so later
 *  calls get a fresh one, which waits until the failed stub's calls settle so it can't
 *  overtake them. A caller's deadline settles the caller only: a call keeps its place in
 *  its line until it was sent and answered, or wasn't sent. */
class OrderedStubs<Stub> {
  private readonly lines = new Map<string, Line<Stub>>()
  /** By target: until when it is paused, and the overloaded answer that paused it. */
  private readonly pauses = new Map<string, { until: number; error: unknown }>()
  private sweepAt = 0

  /** Never throws: a stub that can't be opened rejects the call, and the
   *  next call opens one again. */
  call<T>({ target, open, invoke, options = {} }: StubCall<Stub, T>): Promise<T> {
    this.sweepPauses()
    // Awaited once the calls ahead of it were sent, or never: a rejection
    // before then is this call's to report.
    if (typeof invoke !== 'function') void markHandled(invoke)
    let line: Line<Stub>
    try {
      line = this.lineTo(target, open)
    } catch (err) {
      return Promise.reject(err)
    }
    line.calls++
    const call: QueuedCall<Stub, T> = { target, line, invoke, options, sent: false }
    const settled = this.run(call)
    if (options.deadline === undefined) return settled
    return settleBy(settled, options.deadline, call)
  }

  /** How long `target` stays paused after an overloaded answer, 0 if it isn't. */
  pausedFor(target: string): number {
    const pause = this.pauses.get(target)
    if (pause === undefined) return 0
    const left = pause.until - Date.now()
    if (left <= 0) this.pauses.delete(target)
    return Math.max(left, 0)
  }

  private sweepPauses(): void {
    const now = Date.now()
    if (now < this.sweepAt) return
    this.sweepAt = now + CLOUDFLARE_RETRY_WINDOW_MS
    for (const [target, pause] of this.pauses) {
      if (pause.until <= now) this.pauses.delete(target)
    }
  }

  /** The target's line, a new one where it has none or its line failed. */
  private lineTo(target: string, open: () => Stub): Line<Stub> {
    const line = this.lines.get(target)
    if (line !== undefined && !line.failed) return line
    let tail: Tail | null = null
    if (line !== undefined) tail = { done: line.idle.promise, waiting: 0 }
    const next: Line<Stub> = { stub: open(), tail, idle: createDeferred(), calls: 0, failed: false }
    this.lines.set(target, next)
    return next
  }

  /** With nothing ahead, it invokes in this turn: a stub's calls keep their call order.
   *  Settles once the call was answered, or wasn't sent. */
  private async run<T>(call: QueuedCall<Stub, T>): Promise<T> {
    const { line, invoke } = call
    const ahead = line.tail
    if (ahead !== null) ahead.waiting++
    let place: Deferred<void> | null = null
    let own: Tail | null = null
    if (typeof invoke !== 'function') {
      place = createDeferred()
      own = { done: place.promise, waiting: 0 }
      line.tail = own
    }
    try {
      let sent: Promise<T>
      try {
        if (ahead !== null) {
          await ahead.done
          passed(line, ahead)
        }
        let send: Invoke<Stub, T>
        if (typeof invoke === 'function') send = invoke
        else send = await invoke
        this.assertSendable(call)
        call.sent = true
        sent = send(line.stub)
      } finally {
        // Sent or not, the calls behind it go on: they wait for its sending, never for its answer.
        this.pass(line, place, own)
      }
      return await sent
    } catch (err) {
      this.failed(call, err)
      throw err
    } finally {
      this.settle(call.target, line)
    }
  }

  /** Throws `CallNotSent` where the call is no longer to be sent. */
  private assertSendable({ target, options: { wanted, deadline, paused } }: QueuedCall<Stub, unknown>): void {
    if (wanted?.() === false) throw new CallNotSent(target, 'unwanted')
    if (deadline !== undefined && Date.now() >= deadline) {
      throw new CallNotSent(target, 'past its deadline')
    }
    if (paused === true && this.pausedFor(target) > 0) {
      throw new CallNotSent(target, 'paused', this.pauses.get(target)?.error)
    }
  }

  /** A sent call that failed breaks its line's stub. */
  private failed({ target, line, sent }: QueuedCall<Stub, unknown>, err: unknown): void {
    // What kept it from being sent says nothing of the stub.
    if (!sent) return
    line.failed = true
    // A target that answered overloaded gets no call that opts into its
    // pause while Cloudflare's runtime may still be making its own retries
    // of this one, so ours add none to them.
    if (isOverloaded(err)) {
      this.pauses.set(target, { until: Date.now() + CLOUDFLARE_RETRY_WINDOW_MS, error: err })
    }
  }

  /** The calls waiting for this one go on. */
  private pass(line: Line<Stub>, place: Deferred<void> | null, own: Tail | null): void {
    if (place === null) return
    place.resolve()
    if (own?.waiting === 0 && line.tail === own) line.tail = null
  }

  private settle(target: string, line: Line<Stub>): void {
    if (--line.calls > 0) return
    line.idle.resolve()
    if (this.lines.get(target) === line) this.lines.delete(target)
  }
}

/** A call in its target's line, and whether it left for its target. */
type QueuedCall<Stub, T> = {
  readonly target: string
  readonly line: Line<Stub>
  readonly invoke: Invoke<Stub, T> | Promise<Invoke<Stub, T>>
  readonly options: CallOptions
  sent: boolean
}

/** What is ahead of a call in its line was sent: the last call waiting for
 *  it takes it off the line. It returns in the same turn, so the call is
 *  sent before any call made meanwhile. */
function passed(line: Line<unknown>, ahead: Tail): void {
  if (--ahead.waiting === 0 && line.tail === ahead) line.tail = null
}

/** `settled`'s outcome, or a rejection at `deadline`: not sent, or not answered by then.
 *  What `settled` settles with later goes nowhere. */
function settleBy<T>(settled: Promise<T>, deadline: number, call: { target: string; sent: boolean }): Promise<T> {
  return new Promise<T>((resolve, reject) => {
    const expire = () => {
      if (call.sent) reject(new CallTimedOut(call.target))
      else reject(new CallNotSent(call.target, 'past its deadline'))
    }
    const timer = setTimeout(expire, deadline - Date.now())
    settled.then(
      (value) => {
        clearTimeout(timer)
        resolve(value)
      },
      (err: unknown) => {
        clearTimeout(timer)
        reject(err)
      },
    )
  })
}
