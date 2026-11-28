export { Links }
export type { Frame, LinkTarget, LinkStub, CallOptions, Invoke }

import { createDeferred, type Deferred } from '../../../utils/createDeferred.js'
import type { BroadcastForwardRequest, BroadcastPublishRequest, ForwardLoss, PublishAnswer } from './broadcastRpc.js'
import type { BroadcastDelivery, TelefuncExtensionStub } from './extensions.js'
import { CallNotSent, CallTimedOut, CLOUDFLARE_RETRY_WINDOW_MS, isOverloaded } from './transientRetry.js'

type Frame =
  | { kind: 'publish'; request: BroadcastPublishRequest; slot?: string }
  | { kind: 'forward'; request: BroadcastForwardRequest; slot?: string }
  | { kind: 'deliver'; delivery: BroadcastDelivery; slot?: string }
  | { kind: 'call'; extension: string; method: string; args: unknown[] }

type DataFrame = Exclude<Frame, { kind: 'call' }>
type Invoke<Stub, T> = (stub: Stub) => Promise<T>
type CallOptions = {
  wanted?: () => boolean
  deadline?: number
  paused?: boolean
  bytes?: number
  opensLink?: boolean
}

type LinkTarget = { name: string; hint?: string; byId?: true }

type Answers = {
  publish: PublishAnswer
  forward: ForwardLoss | null
  deliver: number
}

type LinkStub = {
  take(frame: Frame): Promise<unknown>
  [Symbol.dispose](): void
}

type Peer = TelefuncExtensionStub & { telefuncLink(): LinkStub }
type Entry = {
  bytes: number
  slot?: string
  answer: Deferred<unknown>
  send?: (carrier: ActiveCarrier) => Promise<unknown>
  options?: CallOptions
  opens: boolean
}
type ActiveCarrier = { kind: 'open'; end: LinkStub } | { kind: 'unary'; peer: Peer }
type Carrier = { kind: 'closed' } | { kind: 'draining' } | ActiveCarrier

type Line = {
  target: LinkTarget
  queue: Map<symbol, Entry>
  slots: Map<string, symbol>
  queued: number
  inFlight: number
  carrier: Carrier
  lastSentAt: number
  idle?: { timer: ReturnType<typeof setTimeout>; done: Deferred<void> }
}

const WINDOW_BYTES = 1024 * 1024
const QUEUE_BYTES = 16 * WINDOW_BYTES
const IDLE_MS = 1000
const ENTRY_BYTES = 256

/** The outgoing links of one Durable Object. Calls on one RPC session reach the peer in send order. */
class Links {
  private readonly lines = new Map<string, Line>()
  private queued = 0
  private readonly pauses = new Map<string, { until: number; error: unknown }>()

  constructor(
    private readonly peer: (target: LinkTarget) => Peer,
    private readonly keepAlive?: (task: Promise<void>) => void,
  ) {}

  send<F extends DataFrame>(target: LinkTarget, frame: F): Promise<Answers[F['kind']] | undefined> {
    const entry: Entry = {
      bytes: frameBytes(frame),
      slot: frame.slot,
      opens: true,
      answer: createDeferred(),
      send: (carrier) => {
        if (carrier.kind !== 'open') throw new Error('A Cloudflare data frame requires an open link')
        return carrier.end.take(frame)
      },
    }
    this.enqueue(target, Symbol(), entry)
    return entry.answer.promise as Promise<Answers[F['kind']] | undefined>
  }

  /** A deferred invoke reserves its position before its arguments are ready. */
  call<T>(
    target: LinkTarget,
    invoke: Invoke<TelefuncExtensionStub, T> | Promise<Invoke<TelefuncExtensionStub, T>>,
    options?: CallOptions,
  ): Promise<T> {
    const entry: Entry = {
      bytes: ENTRY_BYTES + (options?.bytes ?? 0),
      opens: options?.opensLink === true,
      answer: createDeferred(),
      options,
    }
    const send = (fn: Invoke<TelefuncExtensionStub, T>) => (carrier: ActiveCarrier) => {
      if (carrier.kind === 'unary') return fn(carrier.peer)
      return fn({
        telefuncDurableObjectCall: (extension, method, args) =>
          carrier.end.take({ kind: 'call', extension, method, args }),
      })
    }
    if (typeof invoke === 'function') entry.send = send(invoke)
    const key = Symbol()
    const { line, place } = this.enqueue(target, key, entry)
    if (typeof invoke !== 'function') {
      void invoke.then(
        (fn) => {
          entry.send = send(fn)
          if (line.queue.get(place) === entry) this.pump(line)
        },
        (error: unknown) => this.cancel(line, place, entry, error),
      )
    }
    const { deadline } = options ?? {}
    if (deadline === undefined) return entry.answer.promise as Promise<T>
    return new Promise((resolve, reject) => {
      const timer = setTimeout(() => {
        if (line.queue.get(place) === entry) {
          this.cancel(line, place, entry, new CallNotSent(target.name, 'past its deadline'))
        } else {
          reject(new CallTimedOut(target.name))
        }
      }, deadline - Date.now())
      void entry.answer.promise.then(
        (value) => {
          clearTimeout(timer)
          resolve(value as T)
        },
        (error: unknown) => {
          clearTimeout(timer)
          reject(error)
        },
      )
    })
  }

  pausedFor(target: string): number {
    const pause = this.pauses.get(target)
    if (pause === undefined) return 0
    const left = pause.until - Date.now()
    if (left <= 0) this.pauses.delete(target)
    return Math.max(left, 0)
  }

  private enqueue(target: LinkTarget, key: symbol, entry: Entry): { line: Line; place: symbol } {
    let line = this.lines.get(target.name)
    if (line === undefined) {
      line = {
        target,
        queue: new Map(),
        slots: new Map(),
        queued: 0,
        inFlight: 0,
        carrier: { kind: 'closed' },
        lastSentAt: 0,
      }
      this.lines.set(target.name, line)
    }
    const { slot } = entry
    if (slot === undefined) {
      // Reliable frames mark an order boundary for subsequent lossy frames.
      line.slots.clear()
    }
    const priorKey = slot === undefined ? undefined : line.slots.get(slot)
    if (priorKey !== undefined) {
      const replaced = line.queue.get(priorKey)
      if (replaced !== undefined) {
        this.shift(line, priorKey, replaced)
        replaced.answer.resolve(undefined)
      }
    }
    // A replacement enters at the tail so its order stays relative to surviving frames.
    if (slot !== undefined) line.slots.set(slot, key)
    line.queue.set(key, entry)
    this.count(line, entry.bytes)
    this.pump(line)
    if (this.queued > QUEUE_BYTES) {
      if (slot !== undefined && line.queue.has(key)) {
        this.shift(line, key, entry)
        entry.answer.resolve(undefined)
      } else {
        this.shed()
      }
    }
    return { line, place: key }
  }

  close(): void {
    for (const line of this.lines.values()) this.fail(line, new Error('Cloudflare links closed'))
  }

  private pump(line: Line): void {
    if (line.carrier.kind === 'draining') return
    for (const [key, entry] of line.queue) {
      const { send } = entry
      if (send === undefined) return
      if (line.inFlight > 0 && line.inFlight + entry.bytes > WINDOW_BYTES) return
      if (line.carrier.kind === 'unary' && entry.opens) {
        if (line.inFlight > 0) return
        line.carrier = { kind: 'closed' }
      }
      this.shift(line, key, entry)
      try {
        this.checkWanted(line.target.name, entry.options)
      } catch (error) {
        entry.answer.reject(error)
        continue
      }
      try {
        if (line.carrier.kind === 'closed') {
          const peer = this.peer(line.target)
          if (entry.opens) {
            line.carrier = { kind: 'open', end: peer.telefuncLink() }
            this.checkIdle(line)
          } else {
            line.carrier = { kind: 'unary', peer }
          }
        }
        line.inFlight += entry.bytes
        line.lastSentAt = Date.now()
        void this.dispatch(line, entry, send, line.carrier)
      } catch (error) {
        entry.answer.reject(error)
        this.fail(line, error)
      }
    }
    if (line.inFlight === 0 && line.carrier.kind !== 'open') this.lines.delete(line.target.name)
  }

  private checkWanted(target: string, { wanted, deadline, paused }: CallOptions = {}): void {
    if (wanted?.() === false) throw new CallNotSent(target, 'unwanted')
    if (deadline !== undefined && Date.now() >= deadline) throw new CallNotSent(target, 'past its deadline')
    if (paused === true && this.pausedFor(target) > 0) {
      throw new CallNotSent(target, 'paused', this.pauses.get(target)?.error)
    }
  }

  private async dispatch(
    line: Line,
    entry: Entry,
    send: (carrier: ActiveCarrier) => Promise<unknown>,
    carrier: ActiveCarrier,
  ): Promise<void> {
    try {
      entry.answer.resolve(await send(carrier))
    } catch (error) {
      entry.answer.reject(error)
      if (isOverloaded(error)) {
        this.pauses.set(line.target.name, { until: Date.now() + CLOUDFLARE_RETRY_WINDOW_MS, error })
      }
      if (line.carrier === carrier) {
        // Waiting calls keep their order after a failed carrier drains.
        if (carrier.kind === 'open') this.dispose(line, carrier.end)
        else line.carrier = { kind: 'draining' }
      }
    } finally {
      line.inFlight -= entry.bytes
      if (line.inFlight === 0 && line.carrier.kind === 'draining') {
        line.carrier = { kind: 'closed' }
      }
      this.pump(line)
    }
  }

  private cancel(line: Line, key: symbol, entry: Entry, error: unknown): void {
    if (line.queue.get(key) !== entry) return
    this.shift(line, key, entry)
    entry.answer.reject(error)
    this.pump(line)
  }

  private shift(line: Line, key: symbol, entry: Entry): void {
    line.queue.delete(key)
    const { slot } = entry
    if (slot !== undefined && line.slots.get(slot) === key) line.slots.delete(slot)
    this.count(line, -entry.bytes)
  }

  private count(line: Line, bytes: number): void {
    line.queued += bytes
    this.queued += bytes
  }

  private shed(): void {
    let slowest: Line | undefined
    for (const line of this.lines.values()) {
      if (slowest === undefined || line.queued > slowest.queued) slowest = line
    }
    if (slowest !== undefined) {
      this.fail(slowest, new Error(`Cloudflare link to '${slowest.target.name}' exceeded the outgoing queue budget`))
    }
  }

  private fail(line: Line, error: unknown): void {
    this.count(line, -line.queued)
    for (const entry of line.queue.values()) entry.answer.reject(error)
    line.queue.clear()
    line.slots.clear()
    if (line.carrier.kind === 'open') this.dispose(line, line.carrier.end)
    else line.carrier = { kind: 'draining' }
    if (line.inFlight === 0) this.lines.delete(line.target.name)
  }

  private checkIdle(line: Line, delay = IDLE_MS): void {
    const done = createDeferred()
    const timer = setTimeout(() => {
      done.resolve()
      if (line.carrier.kind !== 'open') return
      const remaining = IDLE_MS - (Date.now() - line.lastSentAt)
      if (remaining > 0) {
        this.checkIdle(line, remaining)
        return
      }
      if (line.inFlight > 0 || line.queue.size > 0) {
        this.checkIdle(line)
        return
      }
      this.dispose(line, line.carrier.end)
      this.lines.delete(line.target.name)
    }, delay)
    line.idle = { timer, done }
    this.keepAlive?.(done.promise)
  }

  private dispose(line: Line, end: LinkStub): void {
    clearTimeout(line.idle?.timer)
    line.idle?.done.resolve()
    line.idle = undefined
    line.carrier = { kind: 'draining' }
    end[Symbol.dispose]()
  }
}

function frameBytes(frame: DataFrame): number {
  const { payload } = frame.kind === 'deliver' ? frame.delivery : frame.request
  return ENTRY_BYTES + (typeof payload === 'string' ? payload.length * 2 : payload.byteLength)
}
