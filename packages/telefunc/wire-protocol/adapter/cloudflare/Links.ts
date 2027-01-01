export { Links, viewedInvoke }
export type { LinkTarget, CallOptions, Invoke, LossyOutcome }

import { assert } from '../../../utils/assert.js'
import { getOrCreate } from '../../../utils/getOrCreate.js'
import { createDeferred, type Deferred } from '../../../utils/createDeferred.js'
import { markHandled } from '../../../utils/markHandled.js'
import { raceTimeout } from '../../../utils/raceTimeout.js'
import { utf8ByteLength } from '../../../utils/utf8ByteLength.js'
import { type BackendError, NotRunError, unansweredWrite } from '../../backend/BackendError.js'
import type { MessageId } from '../../backend/HeardSenders.js'
import { Outage } from '../../backend/Outage.js'
import { ChannelOverflowError } from '../../channel/channelErrors.js'
import type {
  Answers,
  BroadcastDelivery,
  BroadcastPublishRequest,
  Frame,
  LinkStub,
  TakeAnswer,
  TelefuncBroadcastStub,
  TelefuncExtensionStub,
} from './linkProtocol.js'
import { CallNotSent, CallTimedOut, notConnected, restoredError } from './transientRetry.js'
import { CLOUDFLARE_RETRY_WINDOW_MS, isAnswer, isAway, isOverloaded } from './transientRetry.js'
import { contextEnded } from '../../../workarounds/workerdContextEnded.js'
import { OpenTurns } from './OpenTurns.js'
import { TakePace } from './TakePace.js'
import {
  LinkPressure,
  ENTRY_BYTES,
  FORWARD_BYTES,
  HARD_QUEUE_BYTES,
  LARGE_BYTES,
  PUBLISH_BYTES,
  QUEUE_BYTES,
  WINDOW_BYTES,
  type PendingFrame,
  type PressureLine,
} from './linkPressure.js'

type DataFrame = Exclude<Frame, { kind: 'call' }>
type Invoke<Stub, T> = (stub: Stub) => Promise<T>
type CallOptions = {
  /** It waits while the target is away, and goes again, in its place, where it got no answer. As a publish's,
   *  its answer may wait on later hops. */
  outlastsOutage?: true
  // A room call stops scheduling retries at this performance.now() time. Its last attempt can still finish.
  retryUntil?: number
  wanted?: () => boolean
  deadline?: number
  paused?: boolean
  bytes?: number
  opensLink?: boolean
  /** It changes something, so it goes once the link is open. If one that went with the opening failed,
   *  nothing could tell whether it ran. */
  writes?: true
  /** Wait until fewer than this many calls to the target are still awaiting an answer. */
  maxInFlight?: number
}

/** `answersWithin`: how long its open link may answer nothing while calls wait, before it counts as lost. */
type LinkTarget = { name: string; hint?: string; byId?: true; answersWithin?: number }
type LinksOptions = {
  peer: (target: LinkTarget) => TelefuncBroadcastStub
  keepAlive?: (task: Promise<void>) => void
}

/** How a lossy frame's call ended: it went and was answered, a newer one of its slot went
 *  in its place and was answered, or it was dropped without a receipt (including when the
 *  waiter budget is full while a newer frame goes). */
type LossyOutcome<T> = { kind: 'sent' | 'replaced'; answer: T } | { kind: 'dropped' }

/** A lossy frame's `slot`, which a newer frame of it can replace while both wait, and the
 *  `barrier` it keeps its order with, its slot unless given: no frame passes a waiting
 *  frame of its barrier, and a reliable one ends the replacement of those. */
type Order = { slot: string; barrier: string } | { slot?: undefined; barrier?: string }
type Lasting = { number: number; madeAt: number; mayHaveRun: boolean }
type Entry = PendingFrame &
  Order & {
    answer: Deferred<unknown>
    /** The calls of the frames this one replaced: they hear its answer. */
    replaced: Deferred<unknown>[]
    /** The bytes of the frames whose calls are in `replaced`: their callers hold them
     *  till they hear. */
    replacedBytes: number
    send?: (carrier: ActiveCarrier) => Promise<unknown>
    options?: CallOptions
    opens: boolean
    /** Of one that goes again, in its place, once a target that was away is back. */
    lasting?: Lasting
    /** Whether it goes in its turn's take: its receiver answers it at intake, without
     *  waiting on later hops, and it is no larger than `LARGE_BYTES`. */
    batched: boolean
  }
/** Frames that go as one take, the calls their answers settle, and whether its carrier's
 *  pace let it go. */
type PendingTake = { frames: Frame[]; answers: Deferred<unknown>[]; paced: boolean }
type OpenCarrier = {
  kind: 'open'
  end: LinkStub
  /** Whether the peer has answered on it. Later calls stay behind a write that waits for that. */
  opening: 'sent' | 'awaited' | 'done'
  /** The frames of this turn that their receiver answers at intake, which go as the turn ends. */
  pending: PendingTake | null
  /** The takes the peer hasn't answered. */
  unanswered: Set<PendingTake>
  /** Paces the takes of those frames: one it holds back leaves its lossy frames waiting
   *  and its reliable ones unpaced. */
  pace: TakePace
}
type ActiveCarrier = OpenCarrier | { kind: 'unary'; peer: TelefuncBroadcastStub }
type Carrier = { kind: 'closed' } | { kind: 'draining' } | ActiveCarrier

type Timer = { timer: ReturnType<typeof setTimeout>; done: Deferred<void> }

type Line = PressureLine<Entry> & {
  target: LinkTarget
  /** By barrier, then slot, the waiting lossy frame a newer one of that slot replaces. */
  slots: Map<string, Map<string, Entry>>
  inFlight: number
  windowBytes: number
  /** The bytes in flight of the frames larger than `LARGE_BYTES`, which have a window of
   *  their own. */
  largeBytes: number
  carrier: Carrier
  /** The lasting frames that got no answer: they go again before `queue`, in the order they went. */
  again: Entry[]
  retry?: { timer: ReturnType<typeof setTimeout>; at: number }
  /** When the peer last answered, or had nothing to answer. */
  answeredAt: number
  answerTimer?: ReturnType<typeof setTimeout>
  /** Whether the line opened over `IDLE_MS` after its target's last send: it closes once
   *  its first send settles, so a peer that hears from it rarely isn't kept awake, and
   *  billed, through `IDLE_MS` after each send. */
  sparse: boolean
  idle?: Timer
}
/** One pump's pass over a line's queue. */
type Pass = {
  /** Whether the pace held this pass's take back: the lossy frames from there on wait for
   *  the next. */
  held: boolean
  /** The barriers of the lossy frames the pace held back, whose reliable frames wait with
   *  them, as do all after those. */
  heldBarriers?: Set<string>
  /** The barriers of the large lossy frames this pass left waiting for room: a reliable
   *  frame after them waits too, as do their barriers' later frames. */
  passed?: Set<string>
}
const IDLE_MS = 1000
const IDLE_HISTORY = 4096

/** The outgoing links of one Durable Object. Calls on one RPC session reach the peer in
 *  send order. A frame goes in a take, one RPC call: the frames of a turn that their
 *  receiver answers at intake share one. */
class Links {
  private readonly lines = new Map<string, Line>()
  /** By target, when each of the last `IDLE_HISTORY` lines to close idle last sent, which
   *  marks a new line sparse. */
  private readonly lastSends = new Map<string, number>()
  private readonly pressure: LinkPressure<Entry, Line>
  private readonly pauses = new Map<string, { until: number; error: unknown }>()
  private sweepAt = 0
  private readonly openTurns = new OpenTurns()
  /** The bytes of the frames whose calls wait on a newer frame's answer. */
  private replacedBytes = 0
  /** The frames whose answer such calls wait on. */
  private readonly replacedHolders = new Set<Entry>()
  /** Names this object's run as the sender of what goes through here. */
  private readonly sender = new DataView(crypto.getRandomValues(new Uint8Array(8)).buffer).getBigUint64(0)
  private sent = 0
  private lastingMade = 0

  private readonly peer: LinksOptions['peer']
  private readonly keepAlive: LinksOptions['keepAlive']

  constructor({ peer, keepAlive }: LinksOptions) {
    this.peer = peer
    this.keepAlive = keepAlive
    this.pressure = new LinkPressure<Entry, Line>(this.lines, {
      coalesce: (line) => this.coalesceSlots(line),
      drop: (line, entry) => this.drop(line, entry),
      shed: (line) => this.fail(line, queueBudgetError(line.target.name)),
      pump: (line) => this.pump(line),
      keepAlive,
    })
  }

  /** The next message's, for its receivers to know a copy by: it is taken in the turn that sends it. */
  nextMessageId(): MessageId {
    return { sender: this.sender, count: ++this.sent }
  }

  send<F extends DataFrame>(
    target: LinkTarget,
    frame: F,
    options?: { barrier?: string; slot?: never; outlastsOutage?: true },
  ): Promise<Answers[F['kind']]>
  /** A newer frame of `slot` can replace this one while both wait. Its receiver answers
   *  without waiting on later hops. */
  send<F extends DataFrame>(
    target: LinkTarget,
    frame: F,
    options: { slot: string; barrier?: string },
  ): Promise<LossyOutcome<Answers[F['kind']]>>
  send(
    target: LinkTarget,
    frame: DataFrame,
    options?: { slot?: string; barrier?: string; outlastsOutage?: true },
  ): Promise<unknown> {
    let source: BroadcastPublishRequest | BroadcastDelivery
    if (frame.kind === 'publish') source = frame.request
    else source = frame.delivery
    const { payload } = source
    let sharedPayload: object
    let payloadBytes: number
    if (typeof payload === 'string') {
      sharedPayload = source
      payloadBytes = utf8ByteLength(payload)
    } else {
      sharedPayload = payload
      payloadBytes = payload.byteLength
    }
    // Each upstream hop gives the next hop room to report a loss.
    let settledCap: number | undefined
    if (options?.slot === undefined) {
      if (frame.kind === 'publish') settledCap = PUBLISH_BYTES
      if (frame.kind === 'forward' && frame.settled === true) settledCap = FORWARD_BYTES
    }
    const entry: Entry = {
      bytes: ENTRY_BYTES + payloadBytes,
      payload: sharedPayload,
      payloadBytes,
      settledCap,
      ...orderOf(options),
      lasting: this.lastingOf(options),
      opens: true,
      batched: settledCap === undefined && payloadBytes + ENTRY_BYTES <= LARGE_BYTES,
      answer: createDeferred(),
      replaced: [],
      replacedBytes: 0,
      send: (carrier) => {
        assert(carrier.kind === 'open')
        return this.take(carrier, frame, entry.batched)
      },
    }
    this.enqueue(target, entry)
    return entry.answer.promise
  }

  /** A deferred invoke reserves its position before its arguments are ready. */
  call<T>(
    target: LinkTarget,
    invoke: Invoke<TelefuncExtensionStub, T> | Promise<Invoke<TelefuncExtensionStub, T>>,
    options?: CallOptions & { barrier?: string; slot?: never },
  ): Promise<T>
  /** A newer call of `slot` can replace this one while both wait. Its receiver answers
   *  without waiting on later hops. */
  call<T>(
    target: LinkTarget,
    invoke: Invoke<TelefuncExtensionStub, T> | Promise<Invoke<TelefuncExtensionStub, T>>,
    options: CallOptions & { slot: string },
  ): Promise<LossyOutcome<T>>
  call<T>(
    target: LinkTarget,
    invoke: Invoke<TelefuncExtensionStub, T> | Promise<Invoke<TelefuncExtensionStub, T>>,
    options?: CallOptions & { slot?: string; barrier?: string },
  ): Promise<unknown> {
    const payloadBytes = options?.bytes ?? 0
    const lasting = this.lastingOf(options)
    let settledCap: number | undefined
    if (lasting !== undefined) settledCap = PUBLISH_BYTES
    const entry: Entry = {
      bytes: ENTRY_BYTES + payloadBytes,
      payloadBytes,
      settledCap,
      lasting,
      opens: options?.opensLink === true,
      ...orderOf(options),
      batched: options?.slot !== undefined && payloadBytes + ENTRY_BYTES <= LARGE_BYTES,
      answer: createDeferred(),
      replaced: [],
      replacedBytes: 0,
      options,
    }
    if (typeof invoke === 'function') entry.send = this.invokeOn(entry, invoke)
    const line = this.enqueue(target, entry)
    if (line === undefined) {
      if (typeof invoke !== 'function') void markHandled(invoke)
      return entry.answer.promise
    }
    if (typeof invoke !== 'function') void this.prepareInvoke(line, entry, invoke)
    const deadline = options?.deadline
    if (deadline === undefined) return entry.answer.promise
    return this.withDeadline(line, entry, deadline)
  }

  private lastingOf(options?: { outlastsOutage?: true }): Entry['lasting'] {
    if (options?.outlastsOutage !== true) return undefined
    return { number: ++this.lastingMade, madeAt: performance.now(), mayHaveRun: false }
  }

  /** What `open` opens beside the calls, as a WebSocket: the calls to `target` made from
   *  here on go once it is open. `onLate` gets one that opened too late. */
  async openFirst<T>(target: LinkTarget, open: () => Promise<T>, onLate: (opened: T) => void): Promise<T> {
    this.checkWanted(target.name, { paused: true })
    const opening = async () => {
      const opened = await this.openTurns.run(() => this.openInTime(target, open, onLate))
      return async () => opened
    }
    return await this.call(target, opening())
  }

  private async openInTime<T>({ name }: LinkTarget, open: () => Promise<T>, onLate: (opened: T) => void): Promise<T> {
    const opening = open()
    try {
      return await raceTimeout(opening, CLOUDFLARE_RETRY_WINDOW_MS, () => {
        void closeLate(opening, onLate)
        throw new CallTimedOut(name)
      })
    } catch (error) {
      this.pauseIfOverloaded(name, error)
      throw error
    }
  }

  private invokeOn<T>(entry: Entry, invoke: Invoke<TelefuncExtensionStub, T>) {
    return (carrier: ActiveCarrier): Promise<T> => {
      if (carrier.kind === 'unary') return invoke(carrier.peer)
      return invoke({
        telefuncDurableObjectCall: (extension, method, args) =>
          this.take(carrier, { kind: 'call', extension, method, args }, entry.batched),
      })
    }
  }

  private async prepareInvoke<T>(
    line: Line,
    entry: Entry,
    deferred: Promise<Invoke<TelefuncExtensionStub, T>>,
  ): Promise<void> {
    try {
      entry.send = this.invokeOn(entry, await deferred)
    } catch (error) {
      this.cancel(line, entry, error)
      return
    }
    if (line.queue.has(entry)) this.pump(line)
  }

  /** `entry`'s answer, unless `deadline` passes first: then its call fails, not sent
   *  where `entry` still waits. */
  private async withDeadline(line: Line, entry: Entry, deadline: number): Promise<unknown> {
    const late = createDeferred<never>()
    const timer = setTimeout(
      () => {
        const { name } = line.target
        if (line.queue.has(entry)) {
          this.cancel(line, entry, new CallNotSent(name, 'past its deadline'))
        } else late.reject(new CallTimedOut(name))
      },
      Math.max(0, deadline - Date.now()),
    )
    try {
      return await Promise.race([entry.answer.promise, late.promise])
    } finally {
      clearTimeout(timer)
    }
  }

  pausedFor(target: string): number {
    const pause = this.pauses.get(target)
    if (pause === undefined) return 0
    const left = pause.until - Date.now()
    if (left <= 0) this.pauses.delete(target)
    return Math.max(left, 0)
  }

  private pauseIfOverloaded(target: string, error: unknown): void {
    if (!isOverloaded(error)) return
    this.pauses.set(target, { until: Date.now() + CLOUDFLARE_RETRY_WINDOW_MS, error })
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

  private enqueue(target: LinkTarget, entry: Entry): Line | undefined {
    this.sweepPauses()
    const existing = this.lines.get(target.name)
    const waiting = existing !== undefined && waits(existing, entry)
    if (!this.pressure.canEnqueue(entry, existing, waiting)) {
      if (entry.slot === undefined) this.rejectEntry(entry, queueBudgetError(target.name))
      else this.dropEntry(entry)
      return undefined
    }
    const line = existing ?? this.openLine(target)
    if (this.takesSlot(line, entry)) {
      if (line.queue.size === 0) line.waitingSince = Date.now()
      line.queue.add(entry)
      this.pressure.count(line, entry, 1)
    } else {
      this.dropEntry(entry)
    }
    this.pump(line)
    return line
  }

  private openLine(target: LinkTarget): Line {
    const prior = this.lastSends.get(target.name)
    this.lastSends.delete(target.name)
    const line: Line = {
      target,
      queue: new Set(),
      slots: new Map(),
      queued: 0,
      waitingSince: 0,
      hasDuplicates: false,
      inFlight: 0,
      windowBytes: 0,
      largeBytes: 0,
      settledBytes: 0,
      carrier: { kind: 'closed' },
      again: [],
      outage: null,
      answeredAt: 0,
      lastSentAt: -Infinity,
      sparse: prior !== undefined && Date.now() - prior > IDLE_MS,
    }
    this.lines.set(target.name, line)
    return line
  }

  /** Whether `entry` waits on `line`: a reliable frame ends the replacement of its
   *  barrier's waiting frames, and a lossy one can replace the waiting frame of its slot
   *  once coalescing applies, unless pressure refuses it. */
  private takesSlot(line: Line, entry: Entry): boolean {
    const { slot, barrier } = entry
    if (slot === undefined) {
      if (barrier !== undefined) line.slots.delete(barrier)
      return true
    }
    // A frame past the queue budget replaces only once the line's slots are coalesced.
    if (entry.bytes > QUEUE_BYTES && line.slots.get(barrier)?.has(slot)) this.coalesceSlots(line)
    const run = getOrCreate(line.slots, barrier, () => new Map<string, Entry>())
    if (run.has(slot)) {
      if (!this.pressure.canReplace(line, entry)) return false
      line.hasDuplicates = true
    }
    run.set(slot, entry)
    return true
  }

  /** `target` may be another run from here on: what is sent next opens a link to it. */
  reopen(target: string): void {
    const line = this.lines.get(target)
    if (line?.carrier.kind !== 'open') return
    this.dispose(line, line.carrier)
    if (line.inFlight === 0) line.carrier = { kind: 'closed' }
    this.pump(line)
  }

  close(): void {
    for (const line of this.lines.values()) this.fail(line, new Error('Cloudflare links closed'))
    this.lastSends.clear()
    this.pressure.close()
  }

  private pump(line: Line): void {
    this.pressure.coalesceWhenBehind(line)
    const now = Date.now()
    const pass: Pass = { held: false }
    for (const entry of waitingOf(line)) {
      const verdict = this.verdict(line, entry, pass, now)
      if (verdict === 'stop') break
      if (verdict === 'send') {
        this.sendEntry(line, entry, { paced: entry.batched && !pass.held, now })
      }
    }
    if (isSettled(line) && line.carrier.kind !== 'open') this.remove(line)
    this.pressure.afterPump(line)
    this.checkIdle(line)
  }

  private verdict(line: Line, entry: Entry, pass: Pass, now: number): 'send' | 'skip' | 'stop' {
    const { slot, barrier } = entry
    if (entry.send === undefined || line.carrier.kind === 'draining') return 'stop'
    // One at a time tries a target that is away.
    if (line.outage !== null && (line.inFlight > 0 || line.retry !== undefined)) return 'stop'
    if (pass.passed !== undefined && slot === undefined) return 'stop'
    if (slot !== undefined && pass.passed?.has(barrier)) return 'skip'
    const held = heldBack(pass, entry)
    if (held !== undefined) return held
    const blocked = blockedBy(line, entry)
    if (blocked === 'largeBytes' && slot !== undefined) {
      pass.passed ??= new Set()
      pass.passed.add(barrier)
      return 'skip'
    }
    if (blocked !== undefined) return 'stop'
    const { carrier } = line
    if (entry.batched && carrier.kind === 'open' && carrier.pending?.paced !== true) {
      pass.held ||= !carrier.pace.takes(now)
    }
    return heldBack(pass, entry) ?? 'send'
  }

  /** Sends `entry` through `line`'s carrier, which it opens where the line has none;
   *  `paced`, its take counts against the carrier's pace. */
  private sendEntry(line: Line, entry: Entry, { paced, now }: { paced: boolean; now: number }): void {
    const { send } = entry
    assert(send !== undefined)
    assert(line.carrier.kind !== 'draining')
    if (line.carrier.kind === 'unary' && entry.opens) line.carrier = { kind: 'closed' }
    this.shift(line, entry)
    if (entry.lasting?.mayHaveRun && this.pausedFor(line.target.name)) return this.goAgain(line, entry, entry.lasting)
    try {
      this.checkWanted(line.target.name, entry.options)
    } catch (error) {
      this.rejectEntry(entry, error)
      return
    }
    try {
      if (line.carrier.kind === 'closed') {
        const peer = this.peer(line.target)
        if (entry.opens) {
          const end = peer.telefuncLink()
          line.carrier = {
            kind: 'open',
            end,
            opening: 'sent',
            pending: null,
            unanswered: new Set(),
            pace: new TakePace(),
          }
        } else {
          line.carrier = { kind: 'unary', peer }
        }
      }
      if (line.inFlight === 0) line.answeredAt = now
      line.inFlight++
      if (line.carrier.kind === 'open') this.expectAnswer(line, line.carrier)
      line[windowOf(entry)] += entry.bytes
      if (line.lastSentAt !== -Infinity) line.sparse = false
      line.lastSentAt = now
      if (paced && line.carrier.kind === 'open') this.paceTake(line.carrier, now)
      void this.dispatch(line, entry, send, line.carrier)
    } catch (error) {
      const failure = notConnected(line.target.name, error)
      this.rejectEntry(entry, failure)
      this.fail(line, failure)
    }
  }

  /** Sends `frame` through `carrier`: a `batched` one in this turn's take, any other in a
   *  take of its own, after it. */
  private take(carrier: OpenCarrier, frame: Frame, batched: boolean): Promise<unknown> {
    const answer = createDeferred<unknown>()
    if (!batched) {
      this.flush(carrier)
      void sendTake(carrier, { frames: [frame], answers: [answer], paced: false })
      return answer.promise
    }
    const pending = this.turnTake(carrier)
    pending.frames.push(frame)
    pending.answers.push(answer)
    return answer.promise
  }

  private turnTake(carrier: OpenCarrier): PendingTake {
    if (carrier.pending === null) {
      carrier.pending = { frames: [], answers: [], paced: false }
      queueMicrotask(() => this.flush(carrier))
    }
    return carrier.pending
  }

  private paceTake(carrier: OpenCarrier, now: number): void {
    const take = this.turnTake(carrier)
    if (take.paced) return
    take.paced = true
    carrier.pace.sent(take, now)
  }

  private flush(carrier: OpenCarrier): void {
    const { pending } = carrier
    if (pending === null) return
    carrier.pending = null
    void sendTake(carrier, pending)
  }

  private checkWanted(target: string, { wanted, deadline, paused }: CallOptions = {}): void {
    if (wanted?.() === false) throw new CallNotSent(target, 'unwanted')
    if (deadline !== undefined && Date.now() >= deadline) {
      throw new CallNotSent(target, 'past its deadline')
    }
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
    let sent = false
    try {
      const waited = entry.options?.writes && carrier.kind === 'open' && carrier.opening !== 'done'
      if (waited) {
        await this.opened(line, carrier)
        this.checkWanted(line.target.name, entry.options)
      }
      sent = true
      const answering = send(carrier)
      if (waited) {
        carrier.opening = 'done'
        this.pump(line)
      }
      const answer = await answering
      line.outage = null
      this.answerEntry(entry, answer)
    } catch (error) {
      this.pauseIfOverloaded(line.target.name, error)
      if (!isAway(error)) line.outage = null
      if (entry.lasting !== undefined && goesAgain(entry.lasting, error)) this.goAgain(line, entry, entry.lasting)
      else if (!sent || contextEnded(error)) this.rejectEntry(entry, notConnected(line.target.name, error))
      else this.rejectEntry(entry, error)
      if (line.carrier === carrier) {
        // Waiting calls keep their order after a failed carrier drains.
        if (carrier.kind === 'open') this.dispose(line, carrier)
        else line.carrier = { kind: 'draining' }
      }
    } finally {
      line.inFlight--
      line.answeredAt = Date.now()
      if (line.inFlight === 0) {
        clearTimeout(line.answerTimer)
        line.answerTimer = undefined
      }
      line[windowOf(entry)] -= entry.bytes
      if (line.inFlight === 0 && line.carrier.kind === 'draining') line.carrier = { kind: 'closed' }
      this.pump(line)
    }
  }

  /** Waits until the peer has answered on `carrier`. Calls made meanwhile stay behind. */
  private async opened(line: Line, carrier: OpenCarrier): Promise<void> {
    const { name, answersWithin = CLOUDFLARE_RETRY_WINDOW_MS } = line.target
    carrier.opening = 'awaited'
    await raceTimeout(Promise.resolve(carrier.end), answersWithin, () => {
      throw new CallTimedOut(name)
    })
    if (line.carrier !== carrier) throw new CallNotSent(name, 'not connected')
    line.answeredAt = Date.now()
  }

  /** `entry` found its target away: it goes before those that went after it. */
  private goAgain(line: Line, entry: Entry, lasting: Lasting): void {
    const now = performance.now()
    const until = entry.options?.retryUntil ?? Infinity
    line.outage ??= new Outage()
    const pause = this.pausedFor(line.target.name)
    if (now + pause >= until) {
      this.expire(line)
      return this.rejectEntry(entry, unreachableError(line.target.name, true))
    }
    lasting.mayHaveRun = true
    const before = line.again.findLastIndex((other) => (other.lasting?.number ?? 0) < lasting.number)
    line.again.splice(before + 1, 0, entry)
    // Replies can arrive out of order. An earlier frame can bring the next attempt forward.
    const pending = line.retry
    if (pending && (before >= 0 || pending.at <= until)) return
    clearTimeout(pending?.timer)
    const next = pending?.at ?? now + Math.max(line.outage.nextDelay(), pause)
    const at = Math.min(next, until)
    const retry = () => {
      line.retry = undefined
      this.expire(line, line.again[0])
      this.pump(line)
    }
    line.retry = { timer: setTimeout(retry, Math.ceil(at - now)), at }
  }

  /** Rejects what waited for its target as long as it may. */
  private expire(line: Line, retry?: Entry): void {
    const { outage, target } = line
    if (outage === null) return
    const now = performance.now()
    for (const entry of waitingOf(line)) {
      const { lasting } = entry
      if (!lasting) continue
      const until = entry.options?.retryUntil
      if (until !== undefined && entry === retry) continue
      if ((until ?? outage.expiresAt(lasting.madeAt)) > now) continue
      this.shift(line, entry)
      this.rejectEntry(entry, unreachableError(target.name, lasting.mayHaveRun))
    }
  }

  /** An open link whose peer stops answering is given up, as one that broke. */
  private expectAnswer(line: Line, carrier: OpenCarrier): void {
    if (line.answerTimer !== undefined) return
    const { name, answersWithin = CLOUDFLARE_RETRY_WINDOW_MS } = line.target
    const left = line.answeredAt + answersWithin - Date.now()
    line.answerTimer = setTimeout(() => {
      line.answerTimer = undefined
      if (Date.now() < line.answeredAt + answersWithin) return this.expectAnswer(line, carrier)
      const error = new CallTimedOut(name)
      for (const take of carrier.unanswered) for (const answer of take.answers) answer.reject(error)
    }, left)
  }

  private remove(line: Line): void {
    clearTimeout(line.retry?.timer)
    this.lines.delete(line.target.name)
  }

  private cancel(line: Line, entry: Entry, error: unknown): void {
    if (!line.queue.has(entry)) return
    this.shift(line, entry)
    this.rejectEntry(entry, error)
    this.pump(line)
  }

  private shift(line: Line, entry: Entry): void {
    const { slot, barrier } = entry
    if (!line.queue.delete(entry)) {
      line.again.splice(line.again.indexOf(entry), 1)
      return
    }
    if (slot !== undefined) {
      const run = line.slots.get(barrier)
      if (run?.get(slot) === entry) run.delete(slot)
      if (run?.size === 0) line.slots.delete(barrier)
    }
    this.pressure.count(line, entry, -1)
    if (line.queue.size === 0) {
      line.waitingSince = 0
      line.hasDuplicates = false
    }
  }

  private coalesceSlots(line: Line): void {
    if (!line.hasDuplicates) return
    line.slots.clear()
    for (const entry of line.queue.values()) {
      const { slot, barrier } = entry
      if (barrier === undefined) continue
      if (slot === undefined) {
        line.slots.delete(barrier)
        continue
      }
      const run = getOrCreate(line.slots, barrier, () => new Map<string, Entry>())
      const superseded = run.get(slot)
      // Map the successor first: `shift` prunes a run it leaves empty.
      run.set(slot, entry)
      if (superseded === undefined) continue
      this.shift(line, superseded)
      this.replace(superseded, entry)
    }
    line.hasDuplicates = false
  }

  /** `entry` takes on the calls waiting on `superseded`, and its call too while the
   *  frames of all waiting calls fit `HARD_QUEUE_BYTES`. Past that, the calls waiting on
   *  a frame that holds more are dropped now, the most first, so their callers let go of
   *  the frames; where none holds more, this call is. */
  private replace(superseded: Entry, entry: Entry): void {
    const { answer, bytes, replaced } = superseded
    this.replacedHolders.delete(superseded)
    const holds = superseded.replacedBytes + bytes
    while (this.replacedBytes + bytes > HARD_QUEUE_BYTES) {
      let victim: Entry | undefined
      for (const holder of this.replacedHolders) {
        if (holder.replacedBytes > (victim?.replacedBytes ?? holds)) victim = holder
      }
      if (victim === undefined) break
      for (const waiter of this.release(victim)) waiter.resolve({ kind: 'dropped' })
    }
    if (this.replacedBytes + bytes <= HARD_QUEUE_BYTES) {
      replaced.push(answer)
      this.replacedBytes += bytes
      entry.replacedBytes += bytes
    } else {
      answer.resolve({ kind: 'dropped' })
    }
    entry.replaced = replaced
    entry.replacedBytes += superseded.replacedBytes
    if (entry.replacedBytes > 0) this.replacedHolders.add(entry)
  }

  private drop(line: Line, entry: Entry): void {
    this.shift(line, entry)
    this.dropEntry(entry)
  }

  private fail(line: Line, error: unknown): void {
    for (const entry of line.again.splice(0)) this.rejectEntry(entry, error)
    this.pressure.clear(line, (entry) => this.rejectEntry(entry, error))
    line.queue.clear()
    line.slots.clear()
    line.waitingSince = 0
    line.hasDuplicates = false
    if (line.inFlight === 0) this.remove(line)
    if (line.carrier.kind === 'open') this.dispose(line, line.carrier)
    else line.carrier = { kind: 'draining' }
  }

  /** Closes `line`'s open link once idle: a sparse one once settled, any other `IDLE_MS`
   *  after its last send. */
  private checkIdle(line: Line): void {
    if (line.carrier.kind !== 'open' || line.idle !== undefined) return
    const settled = isSettled(line)
    if (line.sparse) {
      // It stays open through the awaiting caller's continuation, which may send on it again.
      if (settled) this.armIdle(line, 0)
      return
    }
    const remaining = IDLE_MS - (Date.now() - line.lastSentAt)
    if (settled && remaining <= 0) {
      this.closeIdle(line, line.carrier)
      return
    }
    let delay = IDLE_MS
    if (remaining > 0) delay = remaining
    this.armIdle(line, delay)
  }

  private armIdle(line: Line, delay: number): void {
    const done = createDeferred()
    const timer = setTimeout(() => {
      line.idle = undefined
      done.resolve()
      if (line.sparse && line.carrier.kind === 'open' && isSettled(line)) {
        this.closeIdle(line, line.carrier)
      } else this.checkIdle(line)
    }, delay)
    line.idle = { timer, done }
    this.track(done.promise)
  }

  private closeIdle(line: Line, carrier: OpenCarrier): void {
    const oldest = this.lastSends.keys().next().value
    if (this.lastSends.size === IDLE_HISTORY && oldest !== undefined) this.lastSends.delete(oldest)
    this.lastSends.set(line.target.name, line.lastSentAt)
    this.lines.delete(line.target.name)
    this.dispose(line, carrier)
  }

  private dispose(line: Line, carrier: OpenCarrier): void {
    this.flush(carrier)
    clearTimeout(line.idle?.timer)
    line.idle?.done.resolve()
    line.idle = undefined
    line.carrier = { kind: 'draining' }
    try {
      carrier.end[Symbol.dispose]()
    } catch (error) {
      console.error(error)
    }
  }

  private answerEntry(entry: Entry, answer: unknown): void {
    if (entry.slot === undefined) return entry.answer.resolve(answer)
    entry.answer.resolve({ kind: 'sent', answer })
    for (const replaced of this.release(entry)) replaced.resolve({ kind: 'replaced', answer })
  }

  private dropEntry(entry: Entry): void {
    const dropped = { kind: 'dropped' }
    entry.answer.resolve(dropped)
    for (const replaced of this.release(entry)) replaced.resolve(dropped)
  }

  private rejectEntry(entry: Entry, error: unknown): void {
    entry.answer.reject(error)
    for (const replaced of this.release(entry)) replaced.reject(error)
  }

  /** The calls of the frames `entry` replaced, which hear its outcome now: their frames
   *  stop counting. */
  private release(entry: Entry): Deferred<unknown>[] {
    const { replaced } = entry
    this.replacedBytes -= entry.replacedBytes
    this.replacedHolders.delete(entry)
    entry.replacedBytes = 0
    entry.replaced = []
    return replaced
  }
}

async function closeLate<T>(opening: Promise<T>, close: (opened: T) => void): Promise<void> {
  let opened: T
  try {
    opened = await opening
  } catch {
    return
  }
  close(opened)
}

/** Whether `entry` waits on `pass` for the pace: a lossy frame skips to the next take,
 *  and a reliable frame of a barrier it held stops the pass, so it passes neither that
 *  barrier's frames nor other reliable ones. */
function heldBack(pass: Pass, { slot, barrier }: Entry): 'skip' | 'stop' | undefined {
  if (!pass.held) return undefined
  if (slot === undefined) {
    if (barrier !== undefined && pass.heldBarriers?.has(barrier)) return 'stop'
    return undefined
  }
  pass.heldBarriers ??= new Set()
  pass.heldBarriers.add(barrier)
  return 'skip'
}

function orderOf({ slot, barrier }: { slot?: string; barrier?: string } = {}): Order {
  if (slot === undefined) return { barrier }
  return { slot, barrier: barrier ?? slot }
}

/** Whether `entry` would wait on `line` instead of leaving in its next pump: behind its
 *  queue, a draining or switching carrier or a full window. The pace holds only lossy
 *  frames. */
function waits(line: Line, entry: Entry): boolean {
  if (!isEmpty(line) || line.outage !== null || line.carrier.kind === 'draining') return true
  return blockedBy(line, entry) !== undefined
}

/** What keeps `entry` waiting on `line`: a write that waits for the link to open, too many calls in
 *  flight, its full window, or the unary calls in flight before it opens a link. */
function blockedBy(line: Line, entry: Entry): ReturnType<typeof windowOf> | 'opening' | 'unary' | 'calls' | undefined {
  if (line.carrier.kind === 'open' && line.carrier.opening === 'awaited') return 'opening'
  const max = entry.options?.maxInFlight
  if (max !== undefined && line.inFlight >= max) return 'calls'
  const window = windowOf(entry)
  const cap = entry.settledCap ?? WINDOW_BYTES
  if (line[window] > 0 && line[window] + entry.bytes > cap) return window
  if (line.carrier.kind === 'unary' && entry.opens && line.inFlight > 0) return 'unary'
  return undefined
}

function isSettled(line: Line): boolean {
  return line.inFlight === 0 && isEmpty(line)
}

function isEmpty({ queue, again }: Line): boolean {
  return queue.size === 0 && again.length === 0
}

/** What waits on `line`, in the order it goes. */
function* waitingOf({ queue, again }: Line): Generator<Entry> {
  if (again.length > 0) yield* [...again]
  yield* queue.values()
}

/** Whether a lasting frame goes again after it failed with `error`. One without a mark says nothing of its cause: the
 *  object stopped a moment ago, or no link takes the frame. That shows at the second try. */
function goesAgain({ mayHaveRun }: Lasting, error: unknown): boolean {
  return isAway(error) || (!isAnswer(error) && !mayHaveRun)
}

function unreachableError(target: string, mayHaveRun: boolean): BackendError {
  const message = `Telefunc can't reach the Durable Object '${target}'`
  if (mayHaveRun) return unansweredWrite('message', 'unreachable', message + '.')
  return new NotRunError({ code: 'unreachable', message })
}

function queueBudgetError(target: string): ChannelOverflowError {
  return new ChannelOverflowError(`Cloudflare link to '${target}' exceeded the outgoing queue budget`)
}

/** The bytes in flight `entry` counts against: a settled frame's, a large frame's, or the
 *  window's. */
function windowOf(entry: Entry): 'settledBytes' | 'largeBytes' | 'windowBytes' {
  if (entry.settledCap !== undefined) return 'settledBytes'
  if (entry.bytes > LARGE_BYTES) return 'largeBytes'
  return 'windowBytes'
}

/** Sends `take` through `carrier`, and settles each of its calls as the peer answered its
 *  frame, or all where the take itself failed. */
async function sendTake(carrier: OpenCarrier, take: PendingTake): Promise<void> {
  const { end, pace, unanswered } = carrier
  unanswered.add(take)
  try {
    const results = await end.take(take.frames)
    if (carrier.opening === 'sent') carrier.opening = 'done'
    assert(results.length === take.answers.length)
    if (take.paced) pace.answered(take, Date.now())
    for (const [i, result] of results.entries()) {
      const answer = take.answers[i]
      assert(answer !== undefined)
      settle(answer, result)
    }
  } catch (error) {
    if (take.paced) pace.failed(take)
    for (const answer of take.answers) answer.reject(error)
  } finally {
    unanswered.delete(take)
  }
}

function settle(answer: Deferred<unknown>, result: TakeAnswer): void {
  if (result.ok) answer.resolve(result.value)
  else answer.reject(restoredError(result.error))
}

/** `invoke` made on `view(peer)`, once a deferred one is ready: its call keeps the place
 *  it was made in. */
function viewedInvoke<View, T>(
  view: (peer: TelefuncExtensionStub) => View,
  invoke: Invoke<View, T> | Promise<Invoke<View, T>>,
): Invoke<TelefuncExtensionStub, T> | Promise<Invoke<TelefuncExtensionStub, T>> {
  const viewed = (ready: Invoke<View, T>) => (peer: TelefuncExtensionStub) => ready(view(peer))
  if (typeof invoke === 'function') return viewed(invoke)
  return whenReady()

  async function whenReady() {
    return viewed(await invoke)
  }
}
