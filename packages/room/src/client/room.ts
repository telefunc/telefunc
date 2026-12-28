export { ClientRoom }

import { assertUsage } from '../utils/assert.js'
import { assertKnownOptions } from '../shared/arguments.js'
import { RoomView, type RoomRemotes } from '../shared/RoomView.js'
import { ClientRoomHandle, type ClientRoomHandleOptions } from './ClientRoomHandle.js'
import type { GivenJoinOptions } from '../shared/arguments.js'
import type { LocalParticipant, RemoteParticipant, Room } from '../types.js'

/** The user's `Room` for one room a telefunction returned: the public methods, over the
 *  handle that does the work, which Room's own code is given instead. */
class ClientRoom extends RoomView implements Room {
  /** @internal Read through the page's tether proxy over the room. */
  declare readonly _remotes: RoomRemotes
  private readonly handle: ClientRoomHandle

  constructor(options: ClientRoomHandleOptions) {
    const handle = new ClientRoomHandle(options)
    super(handle.remotes)
    this.handle = handle
  }

  join(options?: GivenJoinOptions): Promise<LocalParticipant> {
    const joining: Promise<LocalParticipant> = this.handle
      .join(options)
      .then((participant) => participant._handOut(joining))
    return joining
  }

  getParticipants(options?: { hidden?: boolean }): RemoteParticipant[] {
    assertKnownOptions(options, ['hidden'], 'getParticipants()')
    assertUsage(!options?.hidden, 'Hidden participants can only be enumerated on the server')
    return this._read.visible()
  }
}
