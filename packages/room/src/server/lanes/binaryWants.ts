export { emptyBinaryWants, binaryWantsCovers, applyBinaryWantChange, binaryWantChangesTo, forgetMemberWants }
export type { TrackWants, BinaryWants, BinaryWant }

import {
  EVERY_MEMBER,
  EVERY_TRACK,
  type BinaryWantChange,
  type EveryMember,
  type EveryTrack,
  type TrackKey,
} from '../../shared/binary.js'
import { toggle } from '../../utils/sets.js'

/** A want by itself, turned on or off by a `BinaryWantChange`. */
type BinaryWant = Omit<BinaryWantChange, 'on'>
/** Which of a publisher's tracks a holder wants: every track while `all`, and each of
 *  `tracks` either way (`DEFAULT_TRACK` selects the unnamed lane). */
type TrackWants = { all: boolean; tracks: Set<TrackKey> }
/** A member with no wants has no entry. `named` counts the tracks named in all of them. */
type BinaryWants = { everyMember: TrackWants; members: Map<string, TrackWants>; named: number }

function emptyBinaryWants(): BinaryWants {
  return { everyMember: { all: false, tracks: new Set() }, members: new Map(), named: 0 }
}

function wantsTrack(wants: TrackWants, track: TrackKey): boolean {
  return wants.all || wants.tracks.has(track)
}

function binaryWantsCovers(wants: BinaryWants, memberId: string, track: TrackKey): boolean {
  if (wantsTrack(wants.everyMember, track)) return true
  const memberWants = wants.members.get(memberId)
  return memberWants !== undefined && wantsTrack(memberWants, track)
}

/** Whether `change` changed `wants`. */
function applyBinaryWantChange(wants: BinaryWants, { member, track, on }: BinaryWantChange): boolean {
  let wanted: TrackWants | undefined
  if (member === EVERY_MEMBER) wanted = wants.everyMember
  else wanted = wants.members.get(member)
  if (wanted === undefined) {
    if (!on || member === EVERY_MEMBER) return false
    wanted = { all: false, tracks: new Set() }
    wants.members.set(member, wanted)
  }
  if (track === EVERY_TRACK) {
    if (wanted.all === on) return false
    wanted.all = on
  } else {
    if (wanted.tracks.has(track) === on) return false
    toggle(wanted.tracks, track, on)
    if (on) wants.named++
    else wants.named--
  }
  if (member !== EVERY_MEMBER && !wanted.all && wanted.tracks.size === 0) {
    wants.members.delete(member)
  }
  return true
}

/** Drops the wants naming `member`; returns whether it held any. */
function forgetMemberWants(wants: BinaryWants, member: string): boolean {
  const wanted = wants.members.get(member)
  if (wanted === undefined) return false
  wants.named -= wanted.tracks.size
  return wants.members.delete(member)
}

/** The changes that make `wants` hold exactly `pairs`, the ones turning a want off first. */
function binaryWantChangesTo(wants: BinaryWants, pairs: readonly BinaryWant[]): BinaryWantChange[] {
  const wanted = new Map<string | EveryMember, Set<TrackKey | EveryTrack>>()
  for (const { member, track } of pairs) {
    const tracks = wanted.get(member) ?? new Set()
    wanted.set(member, tracks.add(track))
  }
  const changes: BinaryWantChange[] = []
  const turnOffUnwanted = (member: string | EveryMember, { all, tracks }: TrackWants) => {
    const kept = wanted.get(member)
    if (all && !kept?.delete(EVERY_TRACK)) changes.push({ member, track: EVERY_TRACK, on: false })
    for (const track of tracks) {
      if (!kept?.delete(track)) changes.push({ member, track, on: false })
    }
  }
  turnOffUnwanted(EVERY_MEMBER, wants.everyMember)
  for (const [member, memberWants] of wants.members) turnOffUnwanted(member, memberWants)
  for (const [member, tracks] of wanted) {
    for (const track of tracks) changes.push({ member, track, on: true })
  }
  return changes
}
