export { PublishedTracks }

import { DEFAULT_TRACK } from '../../shared/binary.js'
import { ROOM_MEMBER_TRACKS_MAX } from '../../shared/constants.js'
import { RoomError } from '../../shared/errors.js'
import { toggleEntry } from '../../utils/sets.js'

/** The named tracks each member this process owns published on, at most
 *  `ROOM_MEMBER_TRACKS_MAX` a member. */
class PublishedTracks {
  private readonly byMember = new Map<string, Set<string>>()

  /** The member publishes on `track`; whether it is a named track the member didn't
   *  publish on before, which throws once it publishes on `ROOM_MEMBER_TRACKS_MAX`. */
  add(member: string, track: string): boolean {
    if (this.has(member, track)) return false
    if (this.byMember.get(member)?.size === ROOM_MEMBER_TRACKS_MAX) {
      throw new RoomError('LIMIT_REACHED', `A participant publishes on at most ${ROOM_MEMBER_TRACKS_MAX} named tracks`)
    }
    toggleEntry(this.byMember, member, track, true)
    return true
  }

  /** The default track, or a named one the member published on. */
  has(member: string, track: string): boolean {
    return track === DEFAULT_TRACK || this.byMember.get(member)?.has(track) === true
  }

  namedTracks(member: string): Iterable<string> {
    return this.byMember.get(member) ?? []
  }

  forget(member: string): void {
    this.byMember.delete(member)
  }

  clear(): void {
    this.byMember.clear()
  }
}
