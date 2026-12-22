export { PresenceWant }

import type { PresenceEntry, RoomPresenceEvent, RoomWantParts } from '../shared/protocol.js'
import type { RoomModel } from '../shared/RoomModel.js'
import { toggle } from '../utils/sets.js'

type PresenceWantOptions = {
  model: RoomModel
  /** Whether the page holds `member`, whose presence it shows as it sets it
   *  rather than as the server tells it. */
  holdsOnPage: (member: string) => boolean
}

/** Whose presence a page's channel to its room wants, and that presence on
 *  its model, as the server sends it. */
class PresenceWant {
  private readonly model: RoomModel
  private readonly holdsOnPage: (member: string) => boolean
  private all = false
  private readonly members = new Set<string>()
  /** Whether a want turned off since the last `declare()`. */
  private narrowed = false

  constructor({ model, holdsOnPage }: PresenceWantOptions) {
    this.model = model
    this.holdsOnPage = holdsOnPage
  }

  /** `member`'s presence, or every member's for `null`, is wanted or not from now on. */
  change(member: string | null, on: boolean): void {
    if (member === null) this.all = on
    else toggle(this.members, member, on)
    if (!on) this.narrowed = true
  }

  /** The want as its channel declares it, `undefined` for none. The page forgets the
   *  presence it stopped wanting now, not as the want turned off: one turned off and on
   *  again in between keeps what the page has, which the server doesn't send again. */
  declare(): RoomWantParts['presence'] {
    if (this.narrowed) this.forgetUnwanted()
    if (this.all) return true
    if (this.members.size === 0) return undefined
    return [...this.members]
  }

  /** The presence of the members it wants, as the server tells it: one it
   *  stopped wanting since the server sent it is dropped. With `all`, a
   *  member it doesn't list has none. */
  apply({ entries, all }: RoomPresenceEvent): void {
    let updates: Iterable<PresenceEntry> = entries
    if (all) {
      const snapshot = new Map(entries)
      for (const id of this.model.memberIds()) {
        if (!snapshot.has(id)) snapshot.set(id, null)
      }
      updates = snapshot
    }
    for (const [id, presence] of updates) {
      if (this.takes(id)) this.model.setPresence(id, presence)
    }
  }

  /** The server stops sending these members' presence: what the page has of it would go
   *  stale. The page's own members keep theirs. */
  private forgetUnwanted(): void {
    this.narrowed = false
    if (this.all) return
    for (const { id, presence } of this.model.entries()) {
      if (presence === null || this.holdsOnPage(id) || this.members.has(id)) continue
      this.model.setPresence(id, null)
    }
  }

  /** Whether the page shows `member`'s presence as the server tells it: one it
   *  wants, and not one of its own. */
  private takes(member: string): boolean {
    const wanted = this.all || this.members.has(member)
    return wanted && !this.holdsOnPage(member)
  }
}
