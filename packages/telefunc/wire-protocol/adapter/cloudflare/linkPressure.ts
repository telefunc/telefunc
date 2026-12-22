export {
  LinkPressure,
  WINDOW_BYTES,
  LARGE_BYTES,
  QUEUE_BYTES,
  HARD_QUEUE_BYTES,
  ENTRY_BYTES,
  FORWARD_BYTES,
  PUBLISH_BYTES,
}
export type { PendingFrame, PressureLine }

import { createDeferred, type Deferred } from '../../../utils/createDeferred.js'

type PendingFrame = {
  bytes: number
  payload?: object
  payloadBytes: number
  settledCap?: number
  slot?: string
}

type PressureLine<Frame extends PendingFrame = PendingFrame> = {
  queue: Set<Frame>
  queued: number
  waitingSince: number
  lastSentAt: number
  hasDuplicates: boolean
  settledBytes: number
}

type Victim<Frame, Line> = { line: Line; entry: Frame }
/** What a pressure pass frees next: a lossy frame it drops, a line it sheds, or none
 *  until `until`. */
type Relief<Frame, Line> =
  | { kind: 'drop'; victim: Victim<Frame, Line> }
  | { kind: 'shed'; line: Line }
  | { kind: 'wait'; until: number }
type PressureActions<Frame, Line> = {
  coalesce(line: Line): void
  drop(line: Line, entry: Frame): void
  shed(line: Line): void
  pump(line: Line): void
  keepAlive?: (task: Promise<void>) => void
}

const WINDOW_BYTES = 1024 * 1024
/** A frame past it goes in a take and a window of its own, so smaller frames don't wait for it. */
const LARGE_BYTES = WINDOW_BYTES / 16
const QUEUE_BYTES = 16 * WINDOW_BYTES
const HARD_QUEUE_BYTES = 2 * QUEUE_BYTES
const FORWARD_BYTES = QUEUE_BYTES + 2 * WINDOW_BYTES
const PUBLISH_BYTES = QUEUE_BYTES + 3 * WINDOW_BYTES
const BLIP_MS = 50
const STALL_MS = 2_000
const ENTRY_BYTES = 256
const MAX_PAYLOAD_BYTES = 32 * 1024 * 1024 + 1
const MAX_FRAME_BYTES = MAX_PAYLOAD_BYTES + ENTRY_BYTES

class QueueBudget {
  private readonly payloadRefs = new Map<object, number>()
  private payloadBytes = 0
  private overheadBytes = 0

  get bytes(): number {
    return this.payloadBytes + this.overheadBytes
  }

  get payload(): number {
    return this.payloadBytes
  }

  share(entry: PendingFrame): number {
    const { payload, payloadBytes } = entry
    if (payload === undefined) return ENTRY_BYTES + payloadBytes
    return ENTRY_BYTES + payloadBytes / (this.payloadRefs.get(payload) ?? 1)
  }

  count(entry: PendingFrame, delta: 1 | -1): void {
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

  /** The bytes once `entry`, and `joining` where given, count too: a payload they share
   *  counts once. */
  bytesWith(entry: PendingFrame, joining?: PendingFrame): number {
    const bytes = this.payloadWith(entry) + this.overheadBytes + ENTRY_BYTES
    if (joining === undefined) return bytes
    const shared = joining.payload !== undefined && joining.payload === entry.payload
    if (shared) return bytes + ENTRY_BYTES
    return bytes + ENTRY_BYTES + (this.payloadWith(joining) - this.payloadBytes)
  }

  payloadWith(entry: PendingFrame, replaced?: PendingFrame): number {
    let bytes = this.payloadBytes
    const { payload, payloadBytes } = entry
    if (payload !== undefined && replaced?.payload === payload) return bytes
    if (replaced !== undefined) {
      const held = replaced.payload
      if (held === undefined || this.payloadRefs.get(held) === 1) bytes -= replaced.payloadBytes
    }
    if (payload === undefined || !this.payloadRefs.has(payload)) bytes += payloadBytes
    return bytes
  }
}

class LinkPressure<Frame extends PendingFrame, Line extends PressureLine<Frame>> {
  private readonly ordinary = new QueueBudget()
  /** The ordinary budget's reliable frames, which a new reliable frame must fit
   *  `HARD_QUEUE_BYTES` with: lossy frames are the pressure's to drop. */
  private readonly reliable = new QueueBudget()
  private readonly large = new QueueBudget()
  private readonly largeLines = new Set<Line>()
  private readonly settled = new Map<Line, { since: number; grace: number }>()
  /** The lines a pressure pass dropped or coalesced frames of, which it pumps once done. */
  private readonly touched = new Set<Line>()
  private pressureTimer?: { deadline: number; timer: ReturnType<typeof setTimeout>; done: Deferred<void> }

  constructor(
    private readonly lines: ReadonlyMap<string, Line>,
    private readonly actions: PressureActions<Frame, Line>,
  ) {}

  /** Whether `entry` may join `line`, where it `waits` or leaves at once. Past
   *  `HARD_QUEUE_BYTES` of waiting reliable frames, a reliable frame is refused where its
   *  line would hold more than its share of them, so its caller fails instead of a live
   *  link; elsewhere it joins, and the pressure sheds the line holding the most past its
   *  share. Alone on its line, a small one waits only on the line's window and a large
   *  one counts against the large budget. */
  canEnqueue(entry: PendingFrame, line: Line | undefined, waits: boolean): boolean {
    if (entry.slot !== undefined) return entry.bytes <= MAX_FRAME_BYTES
    if (!waits || line === undefined) return true
    if (line.queue.size === 0) {
      if (entry.bytes <= LARGE_BYTES || isLargeFrame(entry.bytes, 1)) return true
    }
    // A line's large reliable frame joins the ordinary budget once another frame waits behind it.
    const first = line.queue.values().next().value
    let joining: Frame | undefined
    if (hasLargeFrame(line) && first?.slot === undefined) joining = first
    if (this.reliable.bytesWith(entry, joining) <= HARD_QUEUE_BYTES) return true
    let holders = 1
    for (const other of this.lines.values()) {
      if (other !== line && this.reliableShare(other) > 0) holders++
    }
    let joiningShare = 0
    if (joining !== undefined) joiningShare = this.reliable.share(joining)
    return this.reliableShare(line) + joiningShare + entry.bytes <= HARD_QUEUE_BYTES / holders
  }

  /** Whether `entry` may replace its slot's waiting frame on `line`: past `QUEUE_BYTES`,
   *  only on a coalesced line it would hold alone, within the large budget. */
  canReplace(line: Line, entry: PendingFrame): boolean {
    if (entry.bytes <= QUEUE_BYTES) return true
    let replaced: Frame | undefined
    if (hasLargeFrame(line)) replaced = line.queue.values().next().value
    return line.queue.size <= 1 && this.large.payloadWith(entry, replaced) <= MAX_PAYLOAD_BYTES
  }

  coalesceWhenBehind(line: Line): void {
    if (!line.hasDuplicates) return
    if (Date.now() >= line.waitingSince + BLIP_MS || this.ordinary.bytes > QUEUE_BYTES) {
      this.actions.coalesce(line)
    }
  }

  afterPump(line: Line): void {
    if (line.queue.size === 1 && line.queued > MAX_FRAME_BYTES) this.actions.shed(line)
    this.updateSettledPressure(line)
    this.checkPressure()
  }

  /** The ordered queue has already inserted or removed the entry. */
  count(line: Line, entry: PendingFrame, delta: 1 | -1): void {
    const wasLarge = isLargeFrame(line.queued, line.queue.size - delta)
    line.queued += delta * entry.bytes
    const isLarge = hasLargeFrame(line)
    if (delta === 1) this.charge(isLarge, entry, delta)
    else this.charge(wasLarge, entry, delta)
    if (wasLarge === isLarge) return
    // A line changing budgets has at most one other frame to move.
    const remaining = line.queue.values().next().value
    if (remaining !== undefined && remaining !== entry) {
      this.charge(wasLarge, remaining, -1)
      this.charge(isLarge, remaining, 1)
    }
    if (isLarge) this.largeLines.add(line)
    else this.largeLines.delete(line)
  }

  clear(line: Line, reject: (entry: Frame) => void): void {
    const large = this.largeLines.delete(line)
    for (const entry of line.queue.values()) {
      this.charge(large, entry, -1)
      reject(entry)
    }
    line.queued = 0
    this.settled.delete(line)
  }

  close(): void {
    this.setPressureTimer(Infinity)
  }

  private charge(large: boolean, entry: PendingFrame, delta: 1 | -1): void {
    if (large) return this.large.count(entry, delta)
    this.ordinary.count(entry, delta)
    if (entry.slot === undefined) this.reliable.count(entry, delta)
  }

  /** The bytes of `reliable` that `line`'s waiting frames hold, a shared payload counting
   *  once across its lines. */
  private reliableShare(line: Line): number {
    if (hasLargeFrame(line)) return 0
    let bytes = 0
    for (const entry of line.queue.values()) {
      if (entry.slot === undefined) bytes += this.reliable.share(entry)
    }
    return bytes
  }

  /** The line holding the most of `reliable` while it exceeds `HARD_QUEUE_BYTES`: more
   *  than its share of them. */
  private reliableHog(): Line | undefined {
    if (this.reliable.bytes <= HARD_QUEUE_BYTES) return undefined
    let hog: Line | undefined
    let most = 0
    for (const line of this.lines.values()) {
      const bytes = this.reliableShare(line)
      if (bytes > most) {
        hog = line
        most = bytes
      }
    }
    return hog
  }

  private updateSettledPressure(line: Line): void {
    let cap: number | undefined
    if (line.queue.size > 1) cap = line.queue.values().next().value?.settledCap
    if (cap !== undefined && line.settledBytes + line.queued > cap) {
      if (!this.settled.has(line)) {
        this.settled.set(line, { since: Date.now(), grace: hopGrace(cap) })
      }
    } else if (this.settled.size > 0) {
      this.settled.delete(line)
    }
  }

  private checkPressure(): void {
    if (
      this.ordinary.bytes <= QUEUE_BYTES &&
      this.large.payload <= MAX_PAYLOAD_BYTES &&
      this.settled.size === 0 &&
      this.pressureTimer === undefined
    )
      return

    if (this.ordinary.bytes > QUEUE_BYTES) {
      for (const line of this.lines.values()) {
        if (!line.hasDuplicates) continue
        this.actions.coalesce(line)
        this.touched.add(line)
        this.updateSettledPressure(line)
      }
    }
    this.checkLargePressure()

    const now = Date.now()
    for (const [line, { since, grace }] of this.settled) {
      if (Math.max(since, line.lastSentAt) + grace <= now) this.actions.shed(line)
    }

    let next = Infinity
    while (this.ordinary.bytes > QUEUE_BYTES) {
      const relief = this.relief(now)
      if (relief.kind === 'wait') {
        next = relief.until
        break
      }
      if (relief.kind === 'shed') {
        this.actions.shed(relief.line)
        continue
      }
      this.drop(relief.victim)
      this.checkLargePressure()
    }
    for (const [line, { since, grace }] of this.settled) {
      next = Math.min(next, Math.max(since, line.lastSentAt) + grace)
    }
    this.setPressureTimer(next)
    const touched = [...this.touched]
    this.touched.clear()
    for (const line of touched) this.actions.pump(line)
  }

  /** Past `QUEUE_BYTES`: the largest lossy frame of a stalled line, or of any line past
   *  `HARD_QUEUE_BYTES`; else the stalled line holding the most reliable frames, or the
   *  reliable hog; else none until the first line stalls. */
  private relief(now: number): Relief<Frame, Line> {
    // Past the hard budget, a live link's lossy frames are victims too.
    const hard = this.ordinary.bytes > HARD_QUEUE_BYTES
    let heaviestReliable: Line | undefined
    let heaviestReliableBytes = 0
    let lossy: Victim<Frame, Line> | undefined
    let lossyShare = 0
    let oldest = Infinity
    for (const line of this.lines.values()) {
      if (line.queued === 0 || hasLargeFrame(line)) continue
      // A send that advances the queue restarts the stall window.
      let grace = this.settled.get(line)?.grace
      grace ??= hopGrace(line.queue.values().next().value?.settledCap)
      const deadline = Math.max(line.waitingSince, line.lastSentAt) + grace
      oldest = Math.min(oldest, deadline)
      const stalled = deadline <= now
      if (!hard && !stalled) continue
      let lineReliable = 0
      for (const entry of line.queue.values()) {
        const share = this.ordinary.share(entry)
        if (entry.slot === undefined) {
          lineReliable += share
        } else if (lossy === undefined || share > lossyShare) {
          lossy = { line, entry }
          lossyShare = share
        }
      }
      if (stalled && lineReliable > heaviestReliableBytes) {
        heaviestReliable = line
        heaviestReliableBytes = lineReliable
      }
    }
    if (lossy !== undefined) return { kind: 'drop', victim: lossy }
    const shed = heaviestReliable ?? this.reliableHog()
    if (shed === undefined) return { kind: 'wait', until: oldest }
    return { kind: 'shed', line: shed }
  }

  private checkLargePressure(): void {
    while (this.large.payload > MAX_PAYLOAD_BYTES) {
      let heaviest: Line | undefined
      let heaviestShare = 0
      let lossy: Victim<Frame, Line> | undefined
      let lossyShare = 0
      for (const line of this.largeLines) {
        const entry = line.queue.values().next().value
        if (entry === undefined) continue
        const share = this.large.share(entry)
        // Choose the newer frame on a tie.
        if (entry.slot !== undefined) {
          if (share >= lossyShare) {
            lossy = { line, entry }
            lossyShare = share
          }
        } else if (share >= heaviestShare) {
          heaviest = line
          heaviestShare = share
        }
      }
      if (lossy !== undefined) this.drop(lossy)
      else if (heaviest !== undefined) this.actions.shed(heaviest)
      else break
    }
  }

  private drop({ line, entry }: Victim<Frame, Line>): void {
    this.actions.drop(line, entry)
    this.updateSettledPressure(line)
    this.touched.add(line)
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
    this.actions.keepAlive?.(done.promise)
  }
}

function hasLargeFrame(line: PressureLine): boolean {
  return isLargeFrame(line.queued, line.queue.size)
}

function isLargeFrame(bytes: number, size: number): boolean {
  return bytes > QUEUE_BYTES && bytes <= MAX_FRAME_BYTES && size === 1
}

function hopGrace(cap?: number): number {
  if (cap === FORWARD_BYTES) return 2 * STALL_MS
  if (cap === PUBLISH_BYTES) return 3 * STALL_MS
  return STALL_MS
}
