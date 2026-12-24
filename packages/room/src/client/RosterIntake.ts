export { RosterIntake }

import { assert } from '../utils/assert.js'
import type { MemberSnapshot, RoomRosterEvent } from '../shared/protocol.js'
import type { MembershipEvent, RoomModel } from '../shared/RoomModel.js'

/** The rosters streaming in or applying, from the first part of the first
 *  until the last applies. */
type Rosters = {
  /** The roster streaming in: its members so far and the part due next. */
  parts: { members: MemberSnapshot[]; next: number } | null
  /** The members of the rosters streaming in or applying, by id, which an
   *  unstamped message may name. */
  pending: Map<string, MemberSnapshot>
  /** The membership events since the stream's first part. Each roster replays them all:
   *  those from before its own first part change nothing it lists. */
  events: readonly MembershipEvent[]
  /** The rosters received and not yet applied, applied in turn. */
  applying: number
  applied: Promise<void>
}

/** The rosters a page's server streams to it in parts, each applied to its
 *  model once whole, in turn. */
class RosterIntake {
  private rosters: Rosters | null = null

  constructor(private readonly model: RoomModel) {}

  /** A member of a roster streaming in or applying, which an unstamped message may name. */
  pending(id: string): MemberSnapshot | undefined {
    return this.rosters?.pending.get(id)
  }

  /** Settles once the rosters received whole are applied. */
  get applied(): Promise<void> | undefined {
    return this.rosters?.applied
  }

  part({ members, part, more }: Extract<RoomRosterEvent, { __r: 'roster' }>): void {
    if (part === 0) {
      this.rosters ??= {
        parts: null,
        pending: new Map(),
        events: this.model.recordMembership(),
        applying: 0,
        applied: Promise.resolve(),
      }
      this.rosters.parts = { members: [], next: 0 }
    }
    const rosters = this.rosters
    // The page gets each roster from its first part on, with no part skipped
    // (`server/lifecycle/RosterStream.ts`).
    assert(rosters !== null && rosters.parts !== null && part === rosters.parts.next, { part })
    const parts = rosters.parts
    for (const member of members) {
      parts.members.push(member)
      rosters.pending.set(member.id, member)
    }
    parts.next++
    if (more) return
    rosters.parts = null
    const apply = () => this.apply(rosters, parts.members)
    rosters.applying++
    if (rosters.applying === 1) rosters.applied = apply()
    else rosters.applied = rosters.applied.then(apply)
  }

  private async apply(rosters: Rosters, members: MemberSnapshot[]): Promise<void> {
    try {
      await this.model.reconcileRoster({ members }, rosters.events)
    } finally {
      rosters.applying--
      if (rosters.parts === null && rosters.applying === 0) {
        this.rosters = null
        this.model.stopRecordingMembership()
      }
    }
  }
}
