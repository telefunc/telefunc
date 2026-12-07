export { LinkPressure, WINDOW_BYTES, ENTRY_BYTES, FORWARD_BYTES, PUBLISH_BYTES }
export type { PendingFrame, PressureLine }

import { createDeferred, type Deferred } from '../../../utils/createDeferred.js'

type PendingFrame = {
  bytes: number
  payload?: object
  payloadBytes: number
  settledCap?: number
  slot?: string
  /** The calls of the frames this one replaced, which wait on its answer. */
  replaced: readonly unknown[]
}

type PressureLine<Frame extends PendingFrame = PendingFrame> = {
  queue: Map<symbol, Frame>
  queued: number
  waitingSince: number
  lastSentAt: number
  hasDuplicates: boolean
  settledBytes: number
}

type Victim<Frame, Line> = { line: Line; key: symbol; entry: Frame }
type PressureActions<Frame, Line> = {
  coalesce(line: Line): void
  drop(line: Line, key: symbol, entry: Frame): void
  shed(line: Line): void
  resume(line: Line): void
  keepAlive?: (task: Promise<void>) => void
}

const WINDOW_BYTES = 1024 * 1024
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
    return (
      overhead(entry) + (payload === undefined ? payloadBytes : payloadBytes / (this.payloadRefs.get(payload) ?? 1))
    )
  }

  count(entry: PendingFrame, delta: 1 | -1): void {
    this.overheadBytes += delta * overhead(entry)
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

  payloadWith(entry: PendingFrame, replaced?: PendingFrame): number {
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

class LinkPressure<Frame extends PendingFrame, Line extends PressureLine<Frame>> {
  private readonly ordinary = new QueueBudget()
  private readonly large = new QueueBudget()
  private readonly largeLines = new Set<Line>()
  private readonly settled = new Map<Line, { since: number; grace: number }>()
  /** The lines a pressure pass dropped frames of, which it pumps once done. */
  private readonly dropped = new Set<Line>()
  private pressureTimer?: { deadline: number; timer: ReturnType<typeof setTimeout>; done: Deferred<void> }

  constructor(
    private readonly lines: ReadonlyMap<string, Line>,
    private readonly actions: PressureActions<Frame, Line>,
  ) {}

  canEnqueue(entry: PendingFrame): boolean {
    return entry.slot === undefined || entry.bytes <= MAX_FRAME_BYTES
  }

  canReplace(line: Line, entry: PendingFrame): boolean {
    if (entry.bytes <= QUEUE_BYTES) return true
    this.actions.coalesce(line)
    const replaced = hasLargeFrame(line) ? line.queue.values().next().value : undefined
    return line.queue.size <= 1 && this.large.payloadWith(entry, replaced) <= MAX_PAYLOAD_BYTES
  }

  coalesceWhenBehind(line: Line): void {
    if (line.hasDuplicates && (Date.now() >= line.waitingSince + BLIP_MS || this.ordinary.bytes > QUEUE_BYTES)) {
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

  /** `change` hands `entry`, which stays queued, the calls of a frame it replaced. */
  recount(line: Line, entry: Frame, change: () => void): void {
    const budget = this.budget(this.largeLines.has(line))
    budget.count(entry, -1)
    change()
    budget.count(entry, 1)
  }

  clear(line: Line, reject: (entry: Frame) => void): void {
    const budget = this.budget(this.largeLines.delete(line))
    for (const entry of line.queue.values()) {
      budget.count(entry, -1)
      reject(entry)
    }
    line.queued = 0
    this.settled.delete(line)
  }

  close(): void {
    this.setPressureTimer(Infinity)
  }

  private budget(large: boolean): QueueBudget {
    return large ? this.large : this.ordinary
  }

  private updateSettledPressure(line: Line): void {
    const cap = line.queue.size > 1 ? line.queue.values().next().value?.settledCap : undefined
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
      const reliable = this.ordinary.bytes > HARD_QUEUE_BYTES ? new QueueBudget() : undefined
      let heaviestReliable: Line | undefined
      let heaviestReliableBytes = 0
      let lossy: Victim<Frame, Line> | undefined
      let lossyShare = 0
      let oldest = Infinity
      for (const line of this.lines.values()) {
        if (line.queued === 0 || hasLargeFrame(line)) continue
        // A send that advances the queue restarts the stall window.
        const grace = this.settled.get(line)?.grace ?? hopGrace(line.queue.values().next().value?.settledCap)
        const deadline = Math.max(line.waitingSince, line.lastSentAt) + grace
        oldest = Math.min(oldest, deadline)
        if (reliable === undefined && deadline > now) continue
        let lineReliable = 0
        for (const [key, entry] of line.queue) {
          const share = this.ordinary.share(entry)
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
        this.drop(lossy)
        this.checkLargePressure()
      } else if (heaviestReliable !== undefined) {
        this.actions.shed(heaviestReliable)
      } else {
        next = Math.min(next, oldest)
        break
      }
    }
    for (const [line, { since, grace }] of this.settled) {
      next = Math.min(next, Math.max(since, line.lastSentAt) + grace)
    }
    this.setPressureTimer(next)
    const dropped = [...this.dropped]
    this.dropped.clear()
    for (const line of dropped) this.actions.resume(line)
  }

  private checkLargePressure(): void {
    while (this.large.payload > MAX_PAYLOAD_BYTES) {
      let heaviest: Line | undefined
      let heaviestShare = 0
      let lossy: Victim<Frame, Line> | undefined
      let lossyShare = 0
      for (const line of this.largeLines) {
        const first = line.queue.entries().next().value
        if (first === undefined) continue
        const [key, entry] = first
        const share = this.large.share(entry)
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
      if (lossy !== undefined) this.drop(lossy)
      else if (heaviest !== undefined) this.actions.shed(heaviest)
      else break
    }
  }

  private drop({ line, key, entry }: Victim<Frame, Line>): void {
    this.actions.drop(line, key, entry)
    this.updateSettledPressure(line)
    this.dropped.add(line)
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

/** Each call waiting on a frame counts as one more entry. */
function overhead(entry: PendingFrame): number {
  return ENTRY_BYTES * (1 + entry.replaced.length)
}

function hopGrace(cap?: number): number {
  if (cap === FORWARD_BYTES) return 2 * STALL_MS
  if (cap === PUBLISH_BYTES) return 3 * STALL_MS
  return STALL_MS
}
