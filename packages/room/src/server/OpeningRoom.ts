export { OpeningRoom }

import { type BroadcastEndOwner, markHandled } from 'telefunc/__internal'
import type { RoomSnapshotMetadata } from '../shared/protocol.js'
import { assertIsNotBrowser } from '../utils/assertIsNotBrowser.js'
import { reportRoomError } from './common/reportRoomError.js'
import type { RoomHandle } from './RoomHandle.js'
import type { RoomStub } from './RoomStub.js'
import type { StubEndpoint } from './pageRequests.js'
import type { Room } from '../types.js'
assertIsNotBrowser()

const OPENING_ROOM_BRAND: unique symbol = Symbol.for('telefunc.OpeningRoom')

/** A room once open, and the handle that does its work. */
type OpenedRoom = { room: Room; handle: RoomHandle }

/** What `Room.open()` returns: a room a telefunction can return at once, while it opens. */
class OpeningRoom {
  readonly [OPENING_ROOM_BRAND] = true

  constructor(
    readonly id: string,
    private opening: Promise<OpenedRoom>,
  ) {
    void markHandled(opening)
  }

  static isOpeningRoom(value: unknown): value is OpeningRoom {
    return value !== null && typeof value === 'object' && OPENING_ROOM_BRAND in value
  }

  /** Runs `act` on the room once open, before anything a page sent reaches it. */
  _onceOpen(act: (room: Room) => void): void {
    this.opening = this.opening.then((opened) => {
      act(opened.room)
      return opened
    })
    void markHandled(this.opening)
  }

  /** A client's view of the room, empty until it is open. What its page sends before waits for the room, in order, and
   *  the page then gets the room's meta and members as events. */
  _openStub(endpoint: StubEndpoint & { page: string }): RoomSnapshotMetadata {
    const { end } = endpoint
    const stub = this.opening.then(({ handle }) => {
      stopListening()
      return handle.openStubLate({ ...endpoint, grantedHidden: new Set() })
    })
    end.setOwner(ownerOnceOpen(stub))
    const stopListening = end.listen(async (message) => await (await stub)._onPageMessage(message))
    stub.catch((err: Error) => {
      reportRoomError(err)
      end.endSubscriptionFailed(err)
    })
    // Before every stored meta, the initial one included
    const metaSeq = -1
    return { channelId: end.id, roomId: this.id, meta: [], closed: false, metaSeq, members: [] }
  }
}

/** Hands `stub` what its page sends before it is there. */
function ownerOnceOpen(stub: Promise<RoomStub>): BroadcastEndOwner {
  async function attach() {
    let opened: RoomStub
    try {
      opened = await stub
    } catch {
      return // `_openStub()` ends the page's view
    }
    opened._onPageAttach()
  }
  return {
    _onPagePublish: async (serialized) => await (await stub)._onPagePublish(serialized),
    _onPagePublishBinary: async (data) => await (await stub)._onPagePublishBinary(data),
    _onPageSubscription: async (kind, on) => (await stub)._onPageSubscription(kind, on),
    _onPageWantParts: async (parts) => (await stub)._onPageWantParts(parts),
    _onPageAttach: () => void attach(),
  }
}
