export { PresenceExchange }

import type { PublishBody } from 'telefunc/__internal'
import { getRoomPlane } from '../../backend/plane.js'
import { assertIsNotBrowser } from '../../utils/assertIsNotBrowser.js'
import { PresenceTick } from '../../shared/PresenceTick.js'
import type { RoomModel } from '../../shared/RoomModel.js'
import type { MemberWants, PresenceEntry, RoomCtrlEnvelope } from '../../shared/protocol.js'
import type { PresenceRelay, RoomIncarnation } from '../common/protocol.js'
import { presenceBody } from '../common/publishBodies.js'
import { reportRoomError } from '../common/reportRoomError.js'
import { commitLane, controlLane, decodePresenceRelay, encodePresenceRelay, encodeRoomRecord } from './lanes.js'
assertIsNotBrowser()

type PresenceAsk = Extract<RoomCtrlEnvelope, { __r: 'presence-ask' }>

/** A page's view of the room, as the exchange sends it presence. */
interface PresencePage {
  /** Whether its page takes a body now: it is attached, took the last one, and
   *  names every member a body names. */
  takesPresence(): boolean
  /** Whether any end of its page holds `member`, whose presence the
   *  page already applies locally. */
  holdsOnPage(member: string): boolean
  relayEventBody(body: PublishBody): void
}

type PresenceExchangeOptions = {
  incarnation: RoomIncarnation
  /** Where presence applies, which tells the handles here. */
  model: RoomModel
  /** This process, as its demand names it. */
  instance: string
}

/** A room's presence between processes and to its pages, once per tick. A
 *  process that may have missed a relay forgets what the others relayed and asks
 *  them for all of theirs again; a relay lost after the backend took it shows at
 *  the member's next change. Nothing is stored: presence lives in the memory of
 *  the processes that follow the room. */
class PresenceExchange {
  private readonly incarnation: RoomIncarnation
  private readonly model: RoomModel
  private readonly instance: string
  private readonly tick = new PresenceTick(() => this.flush())
  /** The presence of each member this process owns that has one:
   *  what an ask relays again. */
  private readonly owned = new Map<string, string>()
  /** What the next tick relays. */
  private readonly outgoing = new Map<string, string | null>()
  /** What the next tick applies, set here or relayed. */
  private readonly incoming = new Map<string, string | null>()
  /** The pages that want presence, each with whose. */
  private readonly pages = new Map<PresencePage, MemberWants>()
  /** The pages owed all of it: new, or behind. */
  private readonly catchingUp = new Set<PresencePage>()
  /** The relays that failed in a row: only the first one's tick is armed
   *  again, so a backend that stays down gets what failed with the next
   *  change or ask, never once per tick. */
  private failedRelays = 0
  /** Whether a tick dropped a presence for a member the model didn't know yet, as an
   *  answer to an ask may reach a view before its roster read lists the member. */
  private missedUnknown = false

  constructor({ incarnation, model, instance }: PresenceExchangeOptions) {
    this.incarnation = incarnation
    this.model = model
    this.instance = instance
  }

  /** Whether a page wants presence. */
  get wanted(): boolean {
    return this.pages.size > 0
  }

  /** A member this process owns set its presence. */
  set(member: string, presence: string | null): void {
    const current = this.owned.get(member) ?? null
    if (current === presence) return
    if (presence === null) this.owned.delete(member)
    else this.owned.set(member, presence)
    this.outgoing.set(member, presence)
    this.incoming.set(member, presence)
    this.tick.due()
  }

  /** A relay of any process, this one's included. */
  onRelay(payload: Uint8Array): void {
    const relay = decodePresenceRelay(payload)
    if (relay.instance === this.instance) return
    for (const [member, presence] of relay.entries) this.incoming.set(member, presence)
    this.tick.due()
  }

  /** Another process asks for the presence of every member this one owns. */
  onAsk({ instance }: PresenceAsk): void {
    if (instance === this.instance || (this.owned.size === 0 && this.outgoing.size === 0)) return
    for (const [member, presence] of this.owned) this.outgoing.set(member, presence)
    this.tick.due()
  }

  /** Asks every other process for its members' presence. */
  ask(): void {
    this.missedUnknown = false
    const ask: PresenceAsk = { __r: 'presence-ask', instance: this.instance }
    const { id, inc } = this.incarnation
    const lane = controlLane(id, inc)
    // A stale commit is a closed room's, which has no presence.
    void commitLane(getRoomPlane().direct, lane, encodeRoomRecord(ask)).catch(reportRoomError)
  }

  /** The roster read reconciled into the model: presence a tick dropped for a member it
   *  didn't list yet is asked for again, while the presence lane delivers. */
  rosterReconciled(presenceReady: boolean): void {
    if (this.missedUnknown && presenceReady) this.ask()
  }

  /** The member left: its presence went from the model with it,
   *  and no tick sends it again. */
  forget(member: string): void {
    this.owned.delete(member)
    this.outgoing.delete(member)
    this.incoming.delete(member)
  }

  /** The presence lane stopped or may miss a relay, such as a clear: what the
   *  other processes relayed lapses at the next tick, which sends each page
   *  that wants presence their clears. */
  forgetRelayed(): void {
    for (const member of this.incoming.keys()) {
      if (!this.owned.has(member)) this.incoming.delete(member)
    }
    for (const { id, presence } of this.model.entries()) {
      if (presence !== null && !this.owned.has(id)) this.incoming.set(id, null)
    }
    if (this.incoming.size > 0) this.tick.due()
  }

  /** Whose presence a page wants, `null` for none: one that starts
   *  wanting a member's is sent all of what it wants. Returns whether it
   *  started or stopped wanting presence. */
  want(page: PresencePage, wants: MemberWants | null): boolean {
    const before = this.pages.get(page)
    if (wants === null) {
      this.catchingUp.delete(page)
      return this.pages.delete(page)
    }
    this.pages.set(page, wants)
    if (!before || widens(before, wants)) {
      this.catchingUp.add(page)
      this.tick.due()
    }
    return !before
  }

  /** A page's wire attached: one that wants presence is sent all of what it wants, as the
   *  wire may have dropped a body it held while away. */
  attached(page: PresencePage): void {
    if (!this.pages.has(page)) return
    this.catchingUp.add(page)
    this.tick.due()
  }

  /** A page's wire caught up: it took the body it held, or got every member. One
   *  catching up is sent all of what it wants. */
  caughtUp(page: PresencePage): void {
    if (this.catchingUp.has(page)) this.tick.due()
  }

  close(): void {
    this.tick.stop()
    this.pages.clear()
    this.catchingUp.clear()
    this.owned.clear()
    this.outgoing.clear()
    this.incoming.clear()
    this.missedUnknown = false
  }

  private flush(): void {
    this.relay()
    this.send(this.apply())
  }

  /** What the members owned here set since the last tick. */
  private relay(): void {
    if (this.outgoing.size === 0) return
    const entries = [...this.outgoing]
    this.outgoing.clear()
    void this.relayEntries(entries)
  }

  /** A relay the backend couldn't take goes again, but for the entries a newer
   *  value replaced, so a dropped clear doesn't leave the member's last presence
   *  showing on the other processes. */
  private async relayEntries(entries: PresenceEntry[]): Promise<void> {
    const { id, inc } = this.incarnation
    const relay: PresenceRelay = { instance: this.instance, entries }
    try {
      await getRoomPlane().relay(id, inc, encodePresenceRelay(relay))
      this.failedRelays = 0
    } catch {
      if (this.model.closed) return
      for (const [member, presence] of entries) {
        if (this.outgoing.has(member)) continue
        const current = this.owned.get(member) ?? null
        if (current === presence) this.outgoing.set(member, presence)
      }
      this.failedRelays++
      if (this.failedRelays === 1) this.tick.due()
    }
  }

  /** Applies what came since the last tick; returns what it changed. */
  private apply(): PresenceEntry[] {
    const changed: PresenceEntry[] = []
    for (const entry of this.incoming) {
      const [member, presence] = entry
      if (this.model.setPresence(member, presence)) changed.push(entry)
      else if (presence !== null && !this.model.hasMember(member)) this.missedUnknown = true
    }
    this.incoming.clear()
    return changed
  }

  /** Each page gets the presence it wants of the members it doesn't hold: what changed,
   *  or all of it once it catches up, so a page that falls behind loses nothing. Pages
   *  taking the full batch share its body. */
  private send(changed: PresenceEntry[]): void {
    let delta: PublishBody | null = null
    let all: PublishBody | null = null
    let allEntries: PresenceEntry[] | null = null
    for (const [page, wants] of this.pages) {
      if (!page.takesPresence()) {
        if (this.catchingUp.has(page)) continue
        if (forPage(changed, wants, page).length > 0) this.catchingUp.add(page)
        continue
      }

      if (this.catchingUp.delete(page)) {
        allEntries ??= this.allEntries()
        const entries = forPage(allEntries, wants, page)
        if (entries.length === allEntries.length) {
          all ??= presenceBody({ __r: 'presence', entries, all: true })
          page.relayEventBody(all)
        } else {
          page.relayEventBody(presenceBody({ __r: 'presence', entries, all: true }))
        }
        continue
      }

      const entries = forPage(changed, wants, page)
      if (entries.length === 0) continue
      if (entries.length === changed.length) {
        delta ??= presenceBody({ __r: 'presence', entries })
        page.relayEventBody(delta)
      } else {
        page.relayEventBody(presenceBody({ __r: 'presence', entries }))
      }
    }
  }

  /** Every member in the model that currently has a presence. */
  private allEntries(): PresenceEntry[] {
    const entries: PresenceEntry[] = []
    for (const { id, presence } of this.model.entries()) {
      if (presence !== null) entries.push([id, presence])
    }
    return entries
  }
}

/** The entries in `source` that `page` wants and doesn't hold on its page; returns
 *  `source` itself for a room-wide subscription when every entry stays. */
function forPage(source: PresenceEntry[], wants: MemberWants, page: PresencePage): PresenceEntry[] {
  if (source.length === 0) return source
  if (wants.all && !source.some(([id]) => page.holdsOnPage(id))) return source
  return source.filter(([id]) => (wants.all || wants.members.has(id)) && !page.holdsOnPage(id))
}

/** Whether `wants` names a member whose presence `before` didn't. */
function widens(before: MemberWants, wants: MemberWants): boolean {
  if (before.all) return false
  return wants.all || [...wants.members].some((id) => !before.members.has(id))
}
