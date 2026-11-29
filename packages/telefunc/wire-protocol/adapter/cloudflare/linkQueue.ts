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
type Payload = string | Uint8Array
type Entry = {
  bytes: number
  payload?: Payload
  payloadBytes: number
  settledCap?: number
  slot?: string
  answer: Deferred<unknown>
  send?: (carrier: ActiveCarrier) => Promise<unknown>
  options?: CallOptions
  opens: boolean
}
type ActiveCarrier = { kind: 'open'; end: LinkStub } | { kind: 'unary'; peer: Peer }
type Carrier = { kind: 'closed' } | { kind: 'draining' } | ActiveCarrier

type Timer = { timer: ReturnType<typeof setTimeout>; done: Deferred<void> }

type Line = {
  target: LinkTarget
  queue: Map<symbol, Entry>
  slots: Map<string, symbol>
  queued: number
  waitingSince: number
  hasDuplicates: boolean
  inFlight: number
  windowBytes: number
  settledBytes: number
  carrier: Carrier
  lastSentAt: number
  idle?: Timer
}
type QueuedLossy = { line: Line; key: symbol; entry: Entry }

const WINDOW_BYTES = 1024 * 1024
const QUEUE_BYTES = 16 * WINDOW_BYTES
const HARD_QUEUE_BYTES = 2 * QUEUE_BYTES
const FORWARD_BYTES = QUEUE_BYTES + 2 * WINDOW_BYTES
const PUBLISH_BYTES = QUEUE_BYTES + 3 * WINDOW_BYTES
const BLIP_MS = 50
const STALL_MS = 500
const IDLE_MS = 1000
const ENTRY_BYTES = 256
const MAX_PAYLOAD_BYTES = 32 * 1024 * 1024 + 1
const MAX_FRAME_BYTES = MAX_PAYLOAD_BYTES + ENTRY_BYTES

class QueueBudget {
  private readonly payloadRefs = new Map<Payload, number>()
  private payloadBytes = 0
  private overheadBytes = 0

  get bytes(): number {
    return this.payloadBytes + this.overheadBytes
  }

  get payload(): number {
    return this.payloadBytes
  }

  share(entry: Entry): number {
    const { payload, payloadBytes } = entry
    return ENTRY_BYTES + (payload === undefined ? payloadBytes : payloadBytes / (this.payloadRefs.get(payload) ?? 1))
  }

  count(entry: Entry, delta: 1 | -1): void {
    this.overheadBytes += delta * ENTRY_BYTES
    const { payload, payloadBytes } = entry
    if (payload === undefined) {
      this.payloadBytes += delta * payloadBytes
      return
    }
    const refs = this.payloadRefs.get(payload) ?? 0
    if (refs === 0) this.payloadBytes += payloadBytes
    if (refs + delta === 0) {
      this.payloadBytes -= payloadBytes
      this.payloadRefs.delete(payload)
    } else {
      this.payloadRefs.set(payload, refs + delta)
    }
  }

  payloadWith(entry: Entry, replaced?: Entry): number {
    let bytes = this.payloadBytes
    const { payload, payloadBytes } = entry
    if (payload !== undefined && replaced?.payload === payload) return bytes
    if (replaced !== undefined && (replaced.payload === undefined || this.payloadRefs.get(replaced.payload) === 1)) {
      bytes -= replaced.payloadBytes
    }
    if (payload === undefined || !this.payloadRefs.has(payload)) bytes += payloadBytes
    return bytes
  }
}

/** The outgoing links of one Durable Object. Calls on one RPC session reach the peer in send order. */
class Links {
  private readonly lines = new Map<string, Line>()
  private readonly ordinaryBudget = new QueueBudget()
  private readonly largeBudget = new QueueBudget()
  private readonly largeLines = new Set<Line>()
  private readonly settledPressure = new Map<Line, { since: number; grace: number }>()
  private pressureTimer?: Timer & { deadline: number }
  private readonly pauses = new Map<string, { until: number; error: unknown }>()
  private sweepAt = 0

  constructor(
    private readonly peer: (target: LinkTarget) => Peer,
    private readonly keepAlive?: (task: Promise<void>) => void,
  ) {}

  send<F extends DataFrame>(target: LinkTarget, frame: F): Promise<Answers[F['kind']] | undefined> {
    this.sweepPauses()
    const { payload } = frame.kind === 'deliver' ? frame.delivery : frame.request
    const payloadBytes = typeof payload === 'string' ? utf8ByteLength(payload) : payload.byteLength
    const entry: Entry = {
      bytes: ENTRY_BYTES + payloadBytes,
      payload,
      payloadBytes,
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
    options?: CallOptions & { slot?: never },
  ): Promise<T>
  call<T>(
    target: LinkTarget,
    invoke: Invoke<TelefuncExtensionStub, T> | Promise<Invoke<TelefuncExtensionStub, T>>,
    options: CallOptions & { slot: string },
  ): Promise<T | undefined>
  call<T>(
    target: LinkTarget,
    invoke: Invoke<TelefuncExtensionStub, T> | Promise<Invoke<TelefuncExtensionStub, T>>,
    options?: CallOptions & { slot?: string },
  ): Promise<T | undefined> {
    this.sweepPauses()
    const payloadBytes = options?.bytes ?? 0
    const entry: Entry = {
      bytes: ENTRY_BYTES + payloadBytes,
      payloadBytes,
      opens: options?.opensLink === true,
      slot: options?.slot,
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
    const links = this
    if (typeof invoke !== 'function') void prepare(invoke)
    const answer = entry.answer.promise as Promise<T | undefined>
    if (options?.deadline === undefined) return answer
    const result = createDeferred<T | undefined>()
    const timer = setTimeout(
      () => {
        if (line.queue.get(place) === entry) {
          links.cancel(line, place, entry, new CallNotSent(target.name, 'past its deadline'))
        } else {
          result.reject(new CallTimedOut(target.name))
        }
      },
      Math.max(0, options.deadline - Date.now()),
    )
    void settle()
    return result.promise

    async function prepare(deferred: Promise<Invoke<TelefuncExtensionStub, T>>): Promise<void> {
      try {
        entry.send = send(await deferred)
      } catch (error) {
        links.cancel(line, place, entry, error)
        return
      }
      if (line.queue.get(place) === entry) links.pump(line)
    }

    async function settle(): Promise<void> {
      try {
        result.resolve(await answer)
      } catch (error) {
        result.reject(error)
      } finally {
        clearTimeout(timer)
      }
    }
  }

  pausedFor(target: string): number {
    const pause = this.pauses.get(target)
    if (pause === undefined) return 0
    const left = pause.until - Date.now()
    if (left <= 0) this.pauses.delete(target)
    return Math.max(left, 0)
  }

  private sweepPauses(): void {
    if (this.pauses.size === 0) return
    const now = Date.now()
    if (now < this.sweepAt) return
    this.sweepAt = now + CLOUDFLARE_RETRY_WINDOW_MS
    for (const [target, pause] of this.pauses) {
      if (pause.until <= now) this.pauses.delete(target)
    }
  }

  track(task: Promise<void>): void {
    this.keepAlive?.(task)
  }

  private enqueue(target: LinkTarget, key: symbol, entry: Entry): Line {
    const existing = this.lines.get(target.name)
    const line = existing ?? {
      target,
      queue: new Map(),
      slots: new Map(),
      queued: 0,
      waitingSince: 0,
      hasDuplicates: false,
      inFlight: 0,
      windowBytes: 0,
      settledBytes: 0,
      carrier: { kind: 'closed' },
      lastSentAt: 0,
    }
    const { slot } = entry
    if (slot !== undefined && entry.bytes > MAX_FRAME_BYTES) {
      entry.answer.resolve(undefined)
      return line
    }
    if (existing === undefined) this.lines.set(target.name, line)
    if (slot === undefined) {
      // Reliable frames mark an order boundary for subsequent lossy frames.
      line.slots.clear()
    } else {
      if (entry.bytes > QUEUE_BYTES && line.slots.has(slot)) {
        this.coalesceSlots(line)
        const replaced = hasLargeFrame(line) ? line.queue.values().next().value : undefined
        if (line.queue.size > 1 || this.largeBudget.payloadWith(entry, replaced) > MAX_PAYLOAD_BYTES) {
          entry.answer.resolve(undefined)
          this.pump(line)
          return line
        }
      }
      line.hasDuplicates ||= line.slots.has(slot)
      line.slots.set(slot, key)
    }
    const wasLarge = hasLargeFrame(line)
    if (line.queue.size === 0) line.waitingSince = Date.now()
    line.queue.set(key, entry)
    this.count(line, entry, 1, wasLarge)
    this.pump(line)
    return line
  }

  close(): void {
    for (const line of this.lines.values()) this.fail(line, new Error('Cloudflare links closed'))
    this.setPressureTimer(Infinity)
  }

  private pump(line: Line): void {
    if (line.hasDuplicates && (Date.now() >= line.waitingSince + BLIP_MS || this.ordinaryQueued > QUEUE_BYTES)) {
      this.coalesceSlots(line)
    }
    for (const [key, entry] of line.queue) {
      const { send } = entry
      if (send === undefined || line.carrier.kind === 'draining') break
      const cap = entry.settledCap
      const inFlightBytes = cap === undefined ? line.windowBytes : line.settledBytes
      if (inFlightBytes > 0 && inFlightBytes + entry.bytes > (cap ?? WINDOW_BYTES)) break
      if (line.carrier.kind === 'unary' && entry.opens) {
        if (line.inFlight > 0) break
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
    if (line.queue.size === 0 && line.inFlight === 0 && line.carrier.kind !== 'open') {
      this.lines.delete(line.target.name)
    }
    if (line.queue.size === 1 && line.queued > MAX_FRAME_BYTES) this.shed(line)
    this.updateSettledPressure(line)
    this.checkPressure()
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
    const wasLarge = hasLargeFrame(line)
    line.queue.delete(key)
    const { slot } = entry
    if (slot !== undefined && line.slots.get(slot) === key) line.slots.delete(slot)
    this.count(line, entry, -1, wasLarge)
    if (line.queue.size === 0) {
      line.waitingSince = 0
      line.hasDuplicates = false
    }
  }

  private count(line: Line, entry: Entry, delta: 1 | -1, wasLarge: boolean): void {
    line.queued += delta * entry.bytes
    const isLarge = hasLargeFrame(line)
    this.budget(delta === 1 ? isLarge : wasLarge).count(entry, delta)
    if (wasLarge === isLarge) return
    // A line changing budgets has at most one other frame to move.
    const remaining = line.queue.values().next().value
    if (remaining !== undefined && remaining !== entry) {
      this.budget(wasLarge).count(remaining, -1)
      this.budget(isLarge).count(remaining, 1)
    }
    if (isLarge) this.largeLines.add(line)
    else this.largeLines.delete(line)
  }

  private budget(large: boolean): QueueBudget {
    return large ? this.largeBudget : this.ordinaryBudget
  }

  private get ordinaryQueued(): number {
    return this.ordinaryBudget.bytes
  }

  private coalesceSlots(line: Line): void {
    if (!line.hasDuplicates) return
    line.slots.clear()
    for (const [key, entry] of line.queue) {
      const { slot } = entry
      if (slot === undefined) {
        line.slots.clear()
      } else {
        const prior = line.slots.get(slot)
        if (prior !== undefined) {
          const superseded = line.queue.get(prior)
          if (superseded !== undefined) {
            this.shift(line, prior, superseded)
            superseded.answer.resolve(undefined)
          }
        }
        line.slots.set(slot, key)
      }
    }
    line.hasDuplicates = false
  }

  private updateSettledPressure(line: Line): void {
    const cap = line.queue.size > 1 ? line.queue.values().next().value?.settledCap : undefined
    if (cap !== undefined && line.settledBytes + line.queued > cap) {
      if (!this.settledPressure.has(line)) {
        this.settledPressure.set(line, { since: Date.now(), grace: hopGrace(cap) })
      }
    } else if (this.settledPressure.size > 0) {
      this.settledPressure.delete(line)
    }
  }

  private checkPressure(): void {
    if (
      this.ordinaryQueued <= QUEUE_BYTES &&
      this.largeBudget.payload <= MAX_PAYLOAD_BYTES &&
      this.settledPressure.size === 0 &&
      this.pressureTimer === undefined
    )
      return

    if (this.ordinaryQueued > QUEUE_BYTES) {
      for (const line of this.lines.values()) {
        if (!line.hasDuplicates) continue
        this.coalesceSlots(line)
        this.updateSettledPressure(line)
      }
    }
    this.checkLargePressure()

    const now = Date.now()
    for (const [line, { since, grace }] of this.settledPressure) {
      if (Math.max(since, line.lastSentAt) + grace <= now) this.shed(line)
    }

    let next = Infinity
    while (this.ordinaryQueued > QUEUE_BYTES) {
      const reliable = this.ordinaryQueued > HARD_QUEUE_BYTES ? new QueueBudget() : undefined
      let heaviestReliable: Line | undefined
      let heaviestReliableBytes = 0
      let lossy: QueuedLossy | undefined
      let lossyShare = 0
      let oldest = Infinity
      for (const line of this.lines.values()) {
        if (line.queued === 0 || hasLargeFrame(line)) continue
        // A send that advances the queue restarts the stall window.
        const grace = this.settledPressure.get(line)?.grace ?? hopGrace(line.queue.values().next().value?.settledCap)
        const deadline = Math.max(line.waitingSince, line.lastSentAt) + grace
        oldest = Math.min(oldest, deadline)
        if (reliable === undefined && deadline > now) continue
        let lineReliable = 0
        for (const [key, entry] of line.queue) {
          const share = this.ordinaryBudget.share(entry)
          if (entry.slot === undefined) {
            reliable?.count(entry, 1)
            lineReliable += share
          } else if (lossy === undefined || share > lossyShare) {
            lossy = { line, key, entry }
            lossyShare = share
          }
        }
        if (lineReliable > heaviestReliableBytes) {
          heaviestReliable = line
          heaviestReliableBytes = lineReliable
        }
      }
      if (lossy !== undefined && (reliable === undefined || reliable.bytes <= HARD_QUEUE_BYTES)) {
        this.drop(lossy.line, lossy.key, lossy.entry)
        this.checkLargePressure()
      } else if (heaviestReliable !== undefined) {
        this.shed(heaviestReliable)
      } else {
        next = Math.min(next, oldest)
        break
      }
    }
    for (const [line, { since, grace }] of this.settledPressure) {
      next = Math.min(next, Math.max(since, line.lastSentAt) + grace)
    }
    this.setPressureTimer(next)
  }

  private checkLargePressure(): void {
    while (this.largeBudget.payload > MAX_PAYLOAD_BYTES) {
      let heaviest: Line | undefined
      let heaviestShare = 0
      let lossy: QueuedLossy | undefined
      let lossyShare = 0
      for (const line of this.largeLines) {
        const first = line.queue.entries().next().value
        if (first === undefined) continue
        const [key, entry] = first
        const share = this.largeBudget.share(entry)
        // Choose the newer frame on a tie.
        if (entry.slot !== undefined) {
          if (share >= lossyShare) {
            lossy = { line, key, entry }
            lossyShare = share
          }
        } else if (share >= heaviestShare) {
          heaviest = line
          heaviestShare = share
        }
      }
      if (lossy !== undefined) this.drop(lossy.line, lossy.key, lossy.entry)
      else if (heaviest !== undefined) this.shed(heaviest)
      else break
    }
  }

  private drop(line: Line, key: symbol, entry: Entry): void {
    this.shift(line, key, entry)
    entry.answer.resolve(undefined)
    this.updateSettledPressure(line)
  }

  private setPressureTimer(deadline: number): void {
    if (deadline === this.pressureTimer?.deadline) return
    clearTimeout(this.pressureTimer?.timer)
    this.pressureTimer?.done.resolve()
    this.pressureTimer = undefined
    if (deadline === Infinity) return
    const done = createDeferred()
    const timer = setTimeout(
      () => {
        done.resolve()
        this.pressureTimer = undefined
        this.checkPressure()
      },
      Math.max(0, deadline - Date.now()),
    )
    this.pressureTimer = { timer, done, deadline }
    this.track(done.promise)
  }

  private shed(line: Line): void {
    this.fail(line, new Error(`Cloudflare link to '${line.target.name}' exceeded the outgoing queue budget`))
  }

  private fail(line: Line, error: unknown): void {
    const budget = this.budget(this.largeLines.delete(line))
    for (const entry of line.queue.values()) {
      budget.count(entry, -1)
      entry.answer.reject(error)
    }
    line.queue.clear()
    line.slots.clear()
    line.queued = 0
    line.waitingSince = 0
    line.hasDuplicates = false
    this.settledPressure.delete(line)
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

function hasLargeFrame(line: Line): boolean {
  return line.queued > QUEUE_BYTES && line.queued <= MAX_FRAME_BYTES && line.queue.size === 1
}

function hopGrace(cap?: number): number {
  if (cap === FORWARD_BYTES) return 2 * STALL_MS
  if (cap === PUBLISH_BYTES) return 3 * STALL_MS
  return STALL_MS
}

function settledCap(frame: DataFrame): number | undefined {
  // Each upstream hop has another MiB in flight to give the next hop room to report a loss.
  if (frame.kind === 'forward' && frame.request.settled === true) return FORWARD_BYTES
  if (frame.kind === 'publish' && !isLossy(frame.request.payload)) return PUBLISH_BYTES
  return undefined
}
