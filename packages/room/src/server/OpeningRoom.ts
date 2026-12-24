export { OpeningRoom }

import { markHandled, toError } from 'telefunc/__internal'
import type { RoomSnapshotMetadata } from '../shared/protocol.js'
import { assertIsNotBrowser } from '../utils/assertIsNotBrowser.js'
import { reportRoomError } from './common/reportRoomError.js'
import type { RoomHandle } from './RoomHandle.js'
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

  /** Runs `act` on the room once open, before its page reaches it. */
  _onceOpen(act: (room: Room) => void): void {
    const { opening } = this
    const acted = async () => {
      const opened = await opening
      act(opened.room)
      return opened
    }
    this.opening = markHandled(acted())
  }

  /** A client's view of the room: an empty one, whose page attaches once the room is open. */
  _openStub(endpoint: StubEndpoint & { page: string }): RoomSnapshotMetadata {
    const { end } = endpoint
    end._ready = this.openStub(endpoint)
    // Before every stored meta, the initial one included
    const metaSeq = -1
    return { channelId: end.id, roomId: this.id, meta: [], closed: false, metaSeq, members: [] }
  }

  private async openStub(endpoint: StubEndpoint & { page: string }): Promise<void> {
    const { end } = endpoint
    try {
      const { handle } = await this.opening
      // Its response failed, or its page left
      if (end.isClosed) return
      handle.openStubLate({ ...endpoint, grantedHidden: new Set() })
    } catch (err) {
      reportRoomError(err)
      end.endSubscriptionFailed(toError(err))
    }
  }
}
