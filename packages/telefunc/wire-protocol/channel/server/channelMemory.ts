export { channelMemory, MemoryAccount, PublishBody }
export type { RoomWait }

import { getGlobalObject } from '../../../utils/getGlobalObject.js'
import { getChannelConfig } from '../../../node/server/serverConfig.js'
import { HEADER } from '../../wire/header.js'
import type { WirePublishInfo } from '../../wire/publishInfo.js'
import { encode, MESSAGE_FRAME_OVERHEAD_MAX_BYTES } from '../../wire/frame.js'
import { utf8ByteLength } from '../../../utils/utf8ByteLength.js'
import { Fifo } from '../../../utils/Fifo.js'
import { assert } from '../../../utils/assert.js'

/** What a held publish takes beyond its share of the body: its head and its entries. */
const HELD_PUBLISH_OVERHEAD_BYTES = 200
/** What a held send takes beyond its payload, its callbacks and promise, rounded up: one
 *  buffered, waiting as a lossy channel's newest, awaiting its answer or credit, kept to
 *  replay, or waiting in a broadcast backend's queue before its subscribers take it. A
 *  lossy send kept to replay is a publish, and holds what one does. */
const HELD_SEND_OVERHEAD_BYTES = 512

/** What an account's holder does for the ledger. `shed` frees what no wire has, down to `toBytes`, and its own object
 *  ends it where its page would miss a message it may not, or at 0. A lossy subscriber's holder only waits on its newest,
 *  so above 0 it frees nothing. One without `shed` refuses instead. `newestUnhanded` is its newest publish where no wire
 *  has it yet. */
type MemoryHolder = {
  shed?(toBytes: number): void
  replaceSuperseded?(stream: string): void
  /** Lets go of what its page can do without, ending nothing: all it holds where
   *  that is only the outcome of a close its page is in, having confirmed the
   *  server's CLOSE, or the lossy publishes a newer one of their stream made stale.
   *  Reclaiming asks it before anything sheds. */
  letGoKept?(): void
  readonly newestUnhanded?: PublishBody | undefined
}

/** A publish's frame to build: `payload` with its `info`, on `stream` (null: one no page
 *  owns), and `to`, the one page it is made for, if any. */
type PublishBodyInput = {
  payload: string | Uint8Array
  info: WirePublishInfo
  stream: string | null
  lossy: boolean
  to?: MemoryHolder
}

/** A publish's frame, which every subscriber on this server holds and sends behind a head of its own. */
class PublishBody {
  readonly frame: Uint8Array<ArrayBuffer>
  /** The accounts holding this body, which the ledger counts once. */
  refs = 0

  constructor(
    frame: Uint8Array<ArrayBuffer>,
    readonly stream: string | null = null,
    readonly lossy = false,
  ) {
    this.frame = frame
  }

  /** One made for `to` alone, as a retained frame a late page reads, replaces
   *  only what `to` holds and ends no other page: no other page gets it, so
   *  where it can't fit, `to` ends (`fits`). */
  static from({ payload, info, stream, lossy, to }: PublishBodyInput): PublishBody {
    let frame: Uint8Array<ArrayBuffer>
    if (typeof payload === 'string') frame = encode.publish(payload, info)
    else frame = encode.publishBinary(payload, info)
    const body = new PublishBody(frame, stream, lossy)
    body.admit(to)
    return body
  }

  get holdCost(): number {
    if (this.refs > 0) return HELD_PUBLISH_OVERHEAD_BYTES
    return HELD_PUBLISH_OVERHEAD_BYTES + this.frame.byteLength
  }

  /** What it holds for one page. */
  get heldBytes(): number {
    return this.frame.byteLength + HELD_PUBLISH_OVERHEAD_BYTES
  }

  /** Releases superseded lossy publishes near the budget, then what pages can do without.
   *  One for every page reclaims from the largest accounts, and if it still cannot fit,
   *  ends pages whose newest publish has no wire, starting with the fewest sharers. */
  private admit(to: MemoryHolder | undefined): void {
    const maxMemory = maxMemoryOf()
    const bytes = this.heldBytes
    // Nothing let go makes room for one that can't fit at all: its own pages end (`fits`), and no other page does.
    if (bytes > maxMemory) return
    const target = shedTarget(maxMemory)
    const most = heldAtMost(maxMemory, memory.reserved)
    if (nearBudget(bytes)) {
      if (this.lossy && this.stream !== null) replaceSuperseded(this.stream, to)
      if (to) return letGoKept()
      if (memory.total + bytes > target) reclaim(bytes, target)
    }
    endPagesUntilFits(bytes, most)
  }

  /** Whether one more page may hold it within `maxMemory`, once `admit` made what room it could. */
  fits(): boolean {
    return memory.total + this.holdCost <= heldAtMost(maxMemoryOf(), memory.reserved)
  }
}

const memory = getGlobalObject('channelMemory.ts', {
  total: 0,
  accounts: new Set<MemoryAccount>(),
  maxMemory: 0,
  maxChannelMemory: 0,
  /** What wires hold as copies, on no account: a replay holds the same bytes. */
  wireCopies: 0,
  /** The sends waiting for room, in the order they were made: at most one per account (`admitSend`). */
  waiting: new Fifo<RoomWait>(),
  /** What the sends waiting for room will hold. Held bytes and these together never pass `maxMemory` (`heldAtMost`). */
  reserved: 0,
  /** Whether a look at `waiting` is queued for the end of this task. */
  wakeQueued: false,
})

/** The bytes one holder holds: a channel's for its page, a wire's copies, a `messages()` queue's or a stream reader's.
 *  Every byte held has an owner, and when that owner ends all it holds goes, wherever it was charged (`release`). */
class MemoryAccount {
  readonly holder: MemoryHolder
  private held = 0
  private unlistedPublishes: Map<PublishBody, number> | null = null
  /** Unlisted, it counts on itself alone till `list`: a channel whose telefunction threw is never listed, and just goes.
   *  Released, it holds nothing and what still runs for its owner, like a listener, lets go of nothing. */
  private state: 'unlisted' | 'listed' | 'released'

  constructor(holder: MemoryHolder = {}, state: 'unlisted' | 'listed' = 'listed') {
    this.holder = holder
    this.state = state
  }

  get heldBytes(): number {
    return this.held
  }

  /** Puts its publishes on the ledger. Its holder admits numeric holds again. */
  list(): void {
    this.held = 0
    this.state = 'listed'
    const publishes = this.unlistedPublishes
    this.unlistedPublishes = null
    if (publishes === null) return
    for (const [body, count] of publishes) {
      for (let i = 0; i < count; i++) this.hold(body)
    }
  }

  /** Only counts: never reclaims, so whoever's mid-mutation finishes first. */
  hold(held: number | PublishBody): void {
    if (this.state !== 'listed') return this.countAside(held, 1)
    if (this.held === 0) memory.accounts.add(this)
    if (typeof held === 'number') {
      this.held += held
      memory.total += held
    } else {
      this.held += held.heldBytes
      memory.total += HELD_PUBLISH_OVERHEAD_BYTES
      if (held.refs === 0) memory.total += held.frame.byteLength
      held.refs++
    }
  }

  /** Holds `bytes` where `admit` admits them, and says whether it did. */
  tryHold(bytes: number): boolean {
    if (!this.admit(bytes)) return false
    this.hold(bytes)
    return true
  }

  letGo(held: number | PublishBody): void {
    if (this.state !== 'listed') return this.countAside(held, -1)
    if (typeof held === 'number') {
      this.held -= held
      memory.total -= held
    } else {
      this.held -= held.heldBytes
      held.refs--
      memory.total -= HELD_PUBLISH_OVERHEAD_BYTES
      if (held.refs === 0) memory.total -= held.frame.byteLength
    }
    if (this.held === 0) memory.accounts.delete(this)
    wakeSoon()
  }

  /** Its owner ended: all it holds goes. Publish bodies have to go first, as others share them. */
  release(): void {
    if (this.state === 'listed') {
      memory.total -= this.held
      memory.accounts.delete(this)
      wakeSoon()
    }
    this.held = 0
    this.unlistedPublishes = null
    this.state = 'released'
  }

  /** Whether `bytes` may be held with nothing let go to make room for them: `admit` then admits them as well. */
  fits(bytes: number): boolean {
    const maxMemory = maxMemoryOf()
    return (
      noneWaitForBudget() &&
      this.held + bytes <= holdsAtMost() &&
      memory.total + bytes <= Math.min(shedTarget(maxMemory), heldAtMost(maxMemory, memory.reserved))
    )
  }

  /** Whether `bytes` may be held; its caller tells whoever asked when not. Near the budget, an account past an equal share
   *  is refused, so one still under it has room. A subscriber cut to make room ends after this returns. */
  admit(bytes: number): boolean {
    const maxMemory = maxMemoryOf()
    // Nothing let go makes room for more than one account may ever hold, so nothing goes for it.
    if (this.held + bytes > holdsAtMost()) return false
    const target = shedTarget(maxMemory)
    if (memory.total + bytes > target) reclaim(bytes, target)
    return admitsAsIs(this, bytes, 0, maxMemory, heldAtMost(maxMemory, memory.reserved))
  }

  /** Whether a send of `bytes` is admitted now, is refused, or is to wait for room (`waitForRoom`), its bytes reserved.
   *  Sends waiting on `maxMemory` go in order, so one made while any waits on it waits too; one past its own channel's
   *  limit holds back no other channel. One is refused where it is past what one account may hold when it holds
   *  nothing, or where `maxMemory` has no room left for it with what is held and what waits. */
  admitSend(bytes: number): 'now' | 'refused' | 'wait' {
    if (bytes > holdsAtMost()) return 'refused'
    if (noneWaitForBudget() && this.admit(bytes)) return 'now'
    return hasRoomFor(bytes) ? 'wait' : 'refused'
  }

  /** A send of `bytes` that `admitSend` found to wait: `go` makes it, holding its bytes (`RoomWait`). */
  waitForRoom<Behind>(bytes: number, go: () => void, inLine: boolean): RoomWait<Behind> {
    return new RoomWait<Behind>(this, bytes, go, inLine)
  }

  private countAside(held: number | PublishBody, sign: 1 | -1): void {
    if (this.state !== 'unlisted') return
    if (typeof held === 'number') {
      this.held += sign * held
      return
    }
    const publishes = (this.unlistedPublishes ??= new Map())
    const count = (publishes.get(held) ?? 0) + sign
    if (count === 0) publishes.delete(held)
    else publishes.set(held, count)
  }
}

/** A send of `bytes` for `account` waiting for room, which `admitSend` found: `go` makes it, holding its bytes, once
 *  `admit` admits them and what the lossy send behind it reserves (`putBehind`). The line is looked at once this task
 *  ends, so a send that fits already goes then. One made out of line (`inLine: false`) reserves nothing, so an account
 *  dropped before the ledger counts it leaves the ledger nothing, till `joinLine`. */
class RoomWait<Behind = unknown> {
  readonly account: MemoryAccount
  readonly bytes: number
  private readonly go: () => void
  private state: 'parked' | 'in-line' | 'gone' = 'parked'
  /** The lossy send to make right after it, and what that reserves. */
  private behind: { send: Behind; bytes: number } | null = null

  constructor(account: MemoryAccount, bytes: number, go: () => void, inLine: boolean) {
    this.account = account
    this.bytes = bytes
    this.go = go
    if (inLine) this.enterLine()
  }

  /** Whether it waits in line: it joined it, and is neither made nor cancelled. */
  get inLine(): boolean {
    return this.state === 'in-line'
  }

  /** What it reserves, which it holds once made: its bytes, and what the lossy send behind it reserves. */
  get reserved(): number {
    return this.bytes + this.behindBytes
  }

  /** What the lossy send behind it reserves. */
  get behindBytes(): number {
    return this.behind?.bytes ?? 0
  }

  /** Puts a parked wait in line, with the lossy send behind it, where `maxMemory` has room for them. */
  joinLine(): boolean {
    if (!hasRoomFor(this.reserved)) return false
    this.enterLine()
    return true
  }

  /** The send `makeSend` makes waits behind it in place of the one that did, reserving `bytes`, where `maxMemory` has
   *  room for what that adds with what is held and what waits, or, while parked, as it joins the line; `makeSend` runs
   *  only then. It goes in this one's turn, never ahead of an older wait. */
  putBehind(bytes: number, makeSend: () => Behind): boolean {
    const added = bytes - this.behindBytes
    if (this.inLine && added > 0 && !hasRoomFor(added)) return false
    const send = makeSend()
    if (this.inLine) {
      if (added > 0) memory.reserved += added
      if (added < 0) unreserve(-added)
    }
    this.behind = { send, bytes }
    return true
  }

  /** The lossy send behind it, which no longer reserves anything: it is made now, or never. */
  takeBehind(): Behind | null {
    const behind = this.behind
    if (behind === null) return null
    this.behind = null
    if (this.inLine) unreserve(behind.bytes)
    return behind.send
  }

  /** It goes now, out of turn, holding what it reserved: its channel ends, and its page reads what was sent first. */
  goNow(): void {
    // Its channel's admission still names it: it goes, or is cancelled, only after that admission moved on.
    assert(this.state !== 'gone')
    if (this.inLine) unreserve(this.bytes)
    this.run()
  }

  /** Its turn came (`wake`): it goes holding what it reserved, so the next one in line sees it held. */
  goInTurn(): void {
    memory.reserved -= this.bytes
    this.run()
  }

  /** It is never made: its reservation goes, and the line moves on without it. */
  cancel(): void {
    assert(this.state !== 'gone')
    if (this.inLine) unreserve(this.reserved)
    this.state = 'gone'
    this.behind = null
  }

  private run(): void {
    try {
      // The callback takes the lossy send while its reservation is still in line.
      this.go()
    } finally {
      this.state = 'gone'
    }
  }

  private enterLine(): void {
    this.state = 'in-line'
    memory.waiting.push(this)
    memory.reserved += this.reserved
    wakeSoon()
  }
}

/** The server's channel memory, past what one account holds: its room, and the copies its wires hold. */
const channelMemory = {
  nearBudget,
  hasRoomFor,
  holdsAtMost,
  holdsEnough,
  maxChannelMemory,
  hasCopyRoom,
  addWireCopies,
  dropWireCopies,
  heldSendBytes,
  heldFrameBytes,
  heldAnswerBytes,
  letGoKept,
}

/** Whether `maxMemory` has room for `bytes` more with what is held and what waits. */
function hasRoomFor(bytes: number): boolean {
  return memory.total + memory.reserved + bytes <= maxMemoryOf()
}

function unreserve(bytes: number): void {
  memory.reserved -= bytes
  wakeSoon()
}

/** Whether `bytes` for `account` fit what is held now and `ahead`, which waits ahead of them: under the target, or, near
 *  the budget, within an equal share and `most`. */
function admitsAsIs(account: MemoryAccount, bytes: number, ahead: number, maxMemory: number, most: number): boolean {
  const total = memory.total + ahead + bytes
  if (total > most) return false
  if (total <= shedTarget(maxMemory)) return true
  // One holding nothing is under any share.
  return account.heldBytes === 0 || account.heldBytes + bytes <= maxMemory / memory.accounts.size
}

/** The room `maxMemory` keeps for sends waiting to be held: the most one channel may hold, within the top eighth. Held
 *  bytes stop short of it, so a send made while the ledger is full can still wait; and with what waits, they never pass
 *  `maxMemory`. */
function waitingRoom(maxMemory: number): number {
  return Math.min(maxChannelMemory(), maxMemory - shedTarget(maxMemory))
}

/** The most bytes held, where `reserved` waits: `maxMemory` less the room for waiting sends, or less what waits. */
function heldAtMost(maxMemory: number, reserved: number): number {
  return maxMemory - Math.max(waitingRoom(maxMemory), reserved)
}

/** Whether no send in line waits on `maxMemory`: one past its channel's limit waits for its own page, and holds back
 *  no other channel. */
function noneWaitForBudget(): boolean {
  if (memory.waiting.length === 0) return true
  const perAccount = holdsAtMost()
  for (const wait of memory.waiting) {
    if (wait.inLine && wait.account.heldBytes + wait.reserved <= perAccount) return false
  }
  return true
}

/** Room freed: the sends in line that fit go, first in line first. One the cap holds back keeps its bytes in reserve, so
 *  the sends behind it take only what is left past it. Room is reclaimed once a look, for the first send that needs it. */
function wake(): void {
  memory.wakeQueued = false
  const maxMemory = maxMemoryOf()
  const target = shedTarget(maxMemory)
  // A send made from the line holds what it reserved, so it goes within the held bytes' room alone.
  const most = maxMemory - waitingRoom(maxMemory)
  // What waits ahead, held back by the cap.
  let ahead = 0
  let reclaimed = false
  const perAccount = holdsAtMost()
  memory.waiting.remove((wait) => {
    if (!wait.inLine) return true
    // It goes with the lossy send behind it.
    const bytes = wait.reserved
    // One past its channel's limit waits for its own page, and holds back no other channel.
    if (wait.account.heldBytes + bytes > perAccount) return false
    if (ahead + memory.total + bytes > most) {
      ahead += bytes
      return false
    }
    if (!reclaimed && memory.total + ahead + bytes > target) {
      reclaimed = true
      reclaim(ahead + bytes, target)
    }
    // One its share holds back leaves its room to the sends behind it, as one past its channel's limit does.
    if (!admitsAsIs(wait.account, bytes, ahead, maxMemory, most)) return false
    wait.goInTurn()
    return true
  })
}

function wakeSoon(): void {
  if (memory.waiting.length === 0 || memory.wakeQueued) return
  memory.wakeQueued = true
  queueMicrotask(wake)
}

/** Lets go of `stream`'s lossy publishes a newer one made stale: `to`'s
 *  alone, or every account's. */
function replaceSuperseded(stream: string, to: MemoryHolder | undefined): void {
  if (to) {
    to.replaceSuperseded?.(stream)
    return
  }
  for (const account of [...memory.accounts]) account.holder.replaceSuperseded?.(stream)
}

/** Ends pages until `bytes` more fit under `most`: those whose newest publish no wire
 *  has, where all its holders are among them. */
function endPagesUntilFits(bytes: number, most: number): void {
  if (memory.total + bytes <= most) return
  for (const [newest, accounts] of newestsThatEndingFrees()) {
    if (memory.total + bytes <= most) return
    if (accounts.length !== newest.refs) continue
    for (const account of accounts) {
      assert(account.holder.shed)
      account.holder.shed(0)
    }
  }
}

/** Fewest sharers first. A body another page has on the wire counts more references than accounts here, so it's left. */
function newestsThatEndingFrees(): [PublishBody, MemoryAccount[]][] {
  const byBody = new Map<PublishBody, MemoryAccount[]>()
  for (const account of memory.accounts) {
    const newest = account.holder.newestUnhanded
    if (!newest) continue
    const accounts = byBody.get(newest)
    if (accounts) accounts.push(account)
    else byBody.set(newest, [account])
  }
  return [...byBody].sort((a, b) => a[1].length - b[1].length)
}

/** What a send of `bytes` holds: its frame, and what it takes beyond that. */
function heldSendBytes(bytes: number): number {
  return heldFrameBytes(bytes + HEADER)
}

/** What `bytes` held for `count` sends, frames kept or payloads queued, hold in all. */
function heldFrameBytes(bytes: number, count = 1): number {
  return bytes + count * HELD_SEND_OVERHEAD_BYTES
}

/** What an answer of `result` holds in a replay, or while its page is away. */
function heldAnswerBytes(result: string): number {
  return heldFrameBytes(utf8ByteLength(result) + MESSAGE_FRAME_OVERHEAD_MAX_BYTES)
}

/** Whether a wire may hand more copies: what a replay shares, a wire's socket can't. The top eighth is theirs, so the
 *  ledger's reclaiming never waits on a wire, nor a wire on it. */
function hasCopyRoom(): boolean {
  return memory.wireCopies < maxMemoryOf() / 8
}

function addWireCopies(bytes: number): void {
  memory.wireCopies += bytes
}

function dropWireCopies(bytes: number): void {
  memory.wireCopies -= bytes
}

/** Whether the server holds enough that it grants its pages no more credit. */
function holdsEnough(): boolean {
  return memory.total + memory.reserved > shedTarget(maxMemoryOf())
}

/** Every holder lets go of what its page can do without (`MemoryHolder.letGoKept`). */
function letGoKept(): void {
  for (const account of memory.accounts) account.holder.letGoKept?.()
}

/** What its page can do without goes first (`letGoKept`). Then everyone above the level
 *  comes down to it. A body shared goes only with its last account, so the level drops
 *  until the total does. An account that can't reach it, its bytes on the wire, leaves
 *  this pass; 1, not 0, as its newest stays. */
function reclaim(need: number, target: number): void {
  // Each caller asks only once over the target.
  assert(memory.total + need > target)
  // An account let go leaves the set as the walk reaches it, which the walk over the rest allows.
  for (const account of memory.accounts) {
    account.holder.letGoKept?.()
    if (memory.total + need <= target) return
  }
  const stuck = new Set<MemoryAccount>()
  while (memory.total + need > target) {
    const largest = largestSheddable(stuck)
    const level = Math.max(1, largest - (memory.total + need - target))
    if (level >= largest) return
    shedTo(level, stuck)
  }
}

/** The most an account whose holder sheds holds, of those not in `stuck`. */
function largestSheddable(stuck: ReadonlySet<MemoryAccount>): number {
  let largest = 0
  for (const account of memory.accounts) {
    if (account.holder.shed && !stuck.has(account) && account.heldBytes > largest) largest = account.heldBytes
  }
  return largest
}

/** Every account whose holder sheds, of those not in `stuck`, comes down to `level`; one that can't joins `stuck`. */
function shedTo(level: number, stuck: Set<MemoryAccount>): void {
  for (const account of [...memory.accounts]) {
    if (!account.holder.shed || stuck.has(account) || account.heldBytes <= level) continue
    account.holder.shed(level)
    if (account.heldBytes > level) stuck.add(account)
  }
}

/** `config.channel` can't change once the server has used it. */
function maxMemoryOf(): number {
  return (memory.maxMemory ||= getChannelConfig().maxMemory)
}

/** The most one channel holds, as `maxMemoryOf`. */
function maxChannelMemory(): number {
  return (memory.maxChannelMemory ||= getChannelConfig().maxChannelMemory)
}

/** The most one account may ever hold: a channel's limit, within what `maxMemory` holds past the room for waiting sends. */
function holdsAtMost(): number {
  const maxMemory = maxMemoryOf()
  return Math.min(maxChannelMemory(), maxMemory - waitingRoom(maxMemory))
}

/** Whether these bytes would cross the shedding target or the room left by waiting sends. */
function nearBudget(bytes: number): boolean {
  const maxMemory = maxMemoryOf()
  return memory.total + bytes > Math.min(shedTarget(maxMemory), heldAtMost(maxMemory, memory.reserved))
}

/** The top eighth is for wires' copies and for those under an equal share. */
function shedTarget(maxMemory: number): number {
  return (maxMemory * 7) / 8
}
