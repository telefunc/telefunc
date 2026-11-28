export { Links }
export type { Frame, LinkTarget, LinkStub, CallOptions, Invoke }

import { createDeferred, type Deferred } from '../../../utils/createDeferred.js'
import { utf8ByteLength } from '../../../utils/utf8ByteLength.js'
import { isLossy } from '../../channel/broadcastPayload.js'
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
  settledCap?: number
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
  windowBytes: number
  settledBytes: number
  carrier: Carrier
  lastSentAt: number
  idle?: { timer: ReturnType<typeof setTimeout>; done: Deferred<void> }
}

const WINDOW_BYTES = 1024 * 1024
const QUEUE_BYTES = 16 * WINDOW_BYTES
const IDLE_MS = 1000
const ENTRY_BYTES = 256
const MAX_FRAME_BYTES = 32 * 1024 * 1024 + 1 + ENTRY_BYTES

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
    const bytes = frameBytes(frame)
    const entry: Entry = {
      bytes,
      settledCap: settledCap(frame),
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
    const place = Symbol()
    const line = this.enqueue(target, place, entry)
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

  track(task: Promise<void>): void {
    this.keepAlive?.(task)
  }

  private enqueue(target: LinkTarget, key: symbol, entry: Entry): Line {
    let line = this.lines.get(target.name)
    if (line === undefined) {
      line = {
        target,
        queue: new Map(),
        slots: new Map(),
        queued: 0,
        inFlight: 0,
        windowBytes: 0,
        settledBytes: 0,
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
    const prior = priorKey === undefined ? undefined : line.queue.get(priorKey)
    if (priorKey !== undefined && prior !== undefined) {
      const growth = entry.bytes - prior.bytes
      if (growth > 0 && !this.fitQueue(line, growth)) {
        entry.answer.resolve(undefined)
        return line
      }
      this.shift(line, priorKey, prior)
      prior.answer.resolve(undefined)
    }
    // A replacement enters at the tail so its order stays relative to surviving frames.
    if (slot !== undefined) line.slots.set(slot, key)
    line.queue.set(key, entry)
    this.count(line, entry.bytes)
    this.pump(line)
    if (line.queued === 0) return line
    const cap = entry.settledCap
    if (cap !== undefined && line.settledBytes + entry.bytes > cap && line.queue.has(key)) {
      const canWait = line.queue.size === 1 && entry.bytes <= MAX_FRAME_BYTES && line.settledBytes <= WINDOW_BYTES
      if (!canWait) {
        this.shed(line)
        return line
      }
    }
    if (this.queued > QUEUE_BYTES && prior === undefined && line.queue.has(key) && !this.fitQueue(line)) {
      if (hasLargeFrame(line) || (slot === undefined && canShed(line))) {
        this.shed(line)
      } else if (slot !== undefined) {
        this.shift(line, key, entry)
        entry.answer.resolve(undefined)
      }
    }
    return line
  }

  close(): void {
    for (const line of this.lines.values()) this.fail(line, new Error('Cloudflare links closed'))
  }

  private pump(line: Line): void {
    if (line.carrier.kind === 'draining') return
    for (const [key, entry] of line.queue) {
      const { send } = entry
      if (send === undefined) return
      const cap = entry.settledCap
      const inFlightBytes = cap === undefined ? line.windowBytes : line.settledBytes
      if (inFlightBytes > 0 && inFlightBytes + entry.bytes > (cap ?? WINDOW_BYTES)) return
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
        line.inFlight++
        if (cap === undefined) line.windowBytes += entry.bytes
        else line.settledBytes += entry.bytes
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
      line.inFlight--
      if (entry.settledCap === undefined) line.windowBytes -= entry.bytes
      else line.settledBytes -= entry.bytes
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

  private fitQueue(line: Line, growth = 0): boolean {
    if (this.queued + growth <= QUEUE_BYTES) return true
    const queued = line.queued + growth
    // A sole large frame uses a separate allowance so it cannot consume a sibling's queue budget.
    const large = hasLargeFrame(line, queued)
    const budget = large ? MAX_FRAME_BYTES : QUEUE_BYTES
    const minimum = growth > 0 || canShed(line) ? queued : 0
    let total = this.queued + growth
    for (const other of this.lines.values()) {
      if (other === line) continue
      const sharesBudget = large ? hasLargeFrame(other) : canShed(other)
      if (!sharesBudget) total -= other.queued
    }
    while (total > budget) {
      let slowest: Line | undefined
      for (const other of this.lines.values()) {
        if (other === line || other.queued < minimum) continue
        if (large ? !hasLargeFrame(other) || other.queued <= queued : !canShed(other)) continue
        if (slowest === undefined || other.queued > slowest.queued) slowest = other
      }
      if (slowest === undefined) return false
      total -= slowest.queued
      this.shed(slowest)
    }
    return true
  }

  private shed(line: Line): void {
    this.fail(line, new Error(`Cloudflare link to '${line.target.name}' exceeded the outgoing queue budget`))
  }

  private fail(line: Line, error: unknown): void {
    this.count(line, -line.queued)
    for (const entry of line.queue.values()) entry.answer.reject(error)
    line.queue.clear()
    line.slots.clear()
    if (line.inFlight === 0) this.lines.delete(line.target.name)
    if (line.carrier.kind === 'open') this.dispose(line, line.carrier.end)
    else line.carrier = { kind: 'draining' }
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
      this.lines.delete(line.target.name)
      this.dispose(line, line.carrier.end)
    }, delay)
    line.idle = { timer, done }
    this.track(done.promise)
  }

  private dispose(line: Line, end: LinkStub): void {
    clearTimeout(line.idle?.timer)
    line.idle?.done.resolve()
    line.idle = undefined
    line.carrier = { kind: 'draining' }
    try {
      end[Symbol.dispose]()
    } catch (error) {
      console.error(error)
    }
  }
}

function canShed(line: Line): boolean {
  return line.queue.size > 1 || line.queued > MAX_FRAME_BYTES
}

function hasLargeFrame(line: Line, queued = line.queued): boolean {
  return line.queue.size === 1 && queued > QUEUE_BYTES && queued <= MAX_FRAME_BYTES
}

function settledCap(frame: DataFrame): number | undefined {
  // A leaf sheds at 1 MiB in flight plus 16 MiB queued. Each upstream hop has another MiB so a
  // healthy relay or authority can report the loss of its stalled peer before its caller sheds it.
  if (frame.kind === 'forward' && frame.request.settled === true) return QUEUE_BYTES + 2 * WINDOW_BYTES
  if (frame.kind === 'publish' && !isLossy(frame.request.payload)) return QUEUE_BYTES + 3 * WINDOW_BYTES
  return undefined
}

function frameBytes(frame: DataFrame): number {
  const { payload } = frame.kind === 'deliver' ? frame.delivery : frame.request
  return ENTRY_BYTES + (typeof payload === 'string' ? utf8ByteLength(payload) : payload.byteLength)
}
