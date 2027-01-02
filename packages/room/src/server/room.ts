export { ServerRoom, roomOf }

import { CHECKED_BY_TYPES, type CheckedByTypes, type ValueShield } from 'telefunc/__internal'
import { assertIsNotBrowser } from '../utils/assertIsNotBrowser.js'
import { getGlobalObject } from '../utils/getGlobalObject.js'
import { assertKnownOptions } from '../shared/arguments.js'
import { RoomView, type RoomRemotes } from '../shared/RoomView.js'
import type { RoomState } from '../shared/RoomState.js'
import type {
  JoinOptions,
  LocalParticipant,
  ParticipantMeta,
  RemoteParticipant,
  Room,
  UniqueJoinOptions,
} from '../types.js'
import { RoomHandle, type RoomHandleOptions } from './RoomHandle.js'
assertIsNotBrowser()

const SERVER_ROOM_BRAND: unique symbol = Symbol.for('telefunc.ServerRoom')

/** The user's `Room` for one `Room.get()`: the public methods, over the handle that does
 *  the work, which Room's own code is given instead. */
class ServerRoom extends RoomView implements Room, CheckedByTypes {
  readonly [SERVER_ROOM_BRAND] = true
  private readonly handle: RoomHandle

  constructor(options: RoomHandleOptions) {
    const handle = new RoomHandle(options)
    super(handle.remotes)
    this.handle = handle
    rooms.set(handle.state, this)
  }

  [CHECKED_BY_TYPES](shield: ValueShield): void {
    this.handle.checks = this.handle.checks.withTypes(shield)
  }

  static isServerRoom(value: unknown): value is ServerRoom {
    return value !== null && typeof value === 'object' && SERVER_ROOM_BRAND in value
  }

  /** The handle a user's `Room` is over, for Room's own code. */
  static handleOf(room: ServerRoom): RoomHandle {
    return room.handle
  }

  protected override get _read(): RoomRemotes {
    this.handle.replica.read()
    return this._remotes
  }

  join(options: UniqueJoinOptions<ParticipantMeta, 'replace'>): Promise<LocalParticipant>
  join(options: UniqueJoinOptions): Promise<LocalParticipant | null>
  join(options?: JoinOptions): Promise<LocalParticipant>
  join(options?: JoinOptions | UniqueJoinOptions): Promise<LocalParticipant | null> {
    return this.handle.join(options)
  }

  getParticipants(options?: { hidden?: boolean }): RemoteParticipant[] {
    assertKnownOptions(options, ['hidden'], 'getParticipants()')
    const remotes = this._read
    if (options?.hidden) return remotes.hidden()
    return remotes.visible()
  }
}

// One map for every module graph of the server, as a Room from one graph is a Room in another.
function createGlobalObject() {
  return {
    /** The `Room` over each state, which the serializer finds a remote's room by. */
    rooms: new WeakMap<RoomState, ServerRoom>(),
  }
}
declare module '../utils/getGlobalObject.js' {
  interface GlobalObjects {
    'server/room.ts': ReturnType<typeof createGlobalObject>
  }
}
const { rooms } = getGlobalObject('server/room.ts', createGlobalObject)

/** The user's `Room` over `state`, if it is a server's. */
function roomOf(state: RoomState): ServerRoom | null {
  return rooms.get(state) ?? null
}
