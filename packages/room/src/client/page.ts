export {
  ownMember,
  holdMember,
  letGoOfMember,
  holdsMember,
  roomOfHeld,
  heldConnection,
  heldConnectionChanged,
  heldPresence,
  heldPresenceChanged,
  addRoom,
  roomsOf,
  followRoom,
  holdRoomOpen,
  releaseRoom,
}

import { tetherTo } from 'telefunc/__internal'
import { getGlobalObject } from '../utils/getGlobalObject.js'
import type { LocalParticipant, RoomSnapshotView } from '../types.js'
import type { ClientParticipant } from './ClientParticipant.js'
import type { ClientRoomHandle } from './ClientRoomHandle.js'

/** What the page as a whole holds of Room, once across its module graphs. */
function createGlobalObject() {
  return {
    /** The members the page holds, joined through any of its rooms or held
     *  through their own channel, by id. */
    heldMembers: new Map<string, ClientParticipant>(),
    /** The subset of `heldMembers` whose channel has opened, so
     *  `heldConnection` reads its `isConnected`. */
    connectedMembers: new Set<string>(),
    /** The page's rooms, each showing a member the page holds as the
     *  page's own connection and presence. */
    rooms: new Set<WeakRef<ClientRoomHandle>>(),
    /** Each member handle's `join()` promise, which keeps a room a
     *  telefunction returned open while reachable. */
    roomHolds: new WeakMap<LocalParticipant, Promise<LocalParticipant>>(),
  }
}
declare module '../utils/getGlobalObject.js' {
  interface GlobalObjects {
    'client/page.ts': ReturnType<typeof createGlobalObject>
  }
}
const { heldMembers, connectedMembers, rooms, roomHolds } = getGlobalObject('client/page.ts', createGlobalObject)

/** Registers `member` as owned by this page from creation, before its channel opens, so
 *  server snapshots never clobber its presence. */
function ownMember(member: ClientParticipant): void {
  heldMembers.set(member.id, member)
}

/** The page holds `member` from now on, until it leaves, and its rooms
 *  show the page's own connection to it. */
function holdMember(member: ClientParticipant): void {
  ownMember(member)
  connectedMembers.add(member.id)
  heldConnectionChanged(member.id, null)
}

/** `member` left: the page lets go of it, unless it already holds another of that id. */
function letGoOfMember(member: ClientParticipant): void {
  if (heldMembers.get(member.id) !== member) return
  heldMembers.delete(member.id)
  connectedMembers.delete(member.id)
}

function holdsMember(id: string): boolean {
  return heldMembers.has(id)
}

/** The room of participant `id`, while this page holds it. */
function roomOfHeld(id: string): string | undefined {
  return heldMembers.get(id)?._roomId
}

function heldConnection(id: string): boolean | null {
  if (!connectedMembers.has(id)) return null
  return heldMembers.get(id)?.isConnected ?? null
}

function heldConnectionChanged(id: string, wasConnected: boolean | null): void {
  for (const room of liveRooms()) {
    room.state.model.heldConnectionChanged(id, wasConnected)
  }
}

function heldPresence(id: string): string | null {
  return heldMembers.get(id)?._presenceSerialized ?? null
}

function heldPresenceChanged(roomId: string, id: string, presence: string | null): void {
  for (const room of roomsOf(roomId)) room.state.model.setPresence(id, presence)
}

/** A room of the page, until the returned function removes it. */
function addRoom(room: ClientRoomHandle): () => void {
  const ref = new WeakRef(room)
  rooms.add(ref)
  return () => void rooms.delete(ref)
}

function* roomsOf(roomId: string): Generator<ClientRoomHandle> {
  for (const room of liveRooms()) if (room.id === roomId) yield room
}

/** Calls `callback` with room `roomId` as this page has it, now and as it changes, until the
 *  returned function, which holds the room open, is called. Null where no telefunction
 *  returned the room to the page. */
function followRoom(roomId: string, callback: (room: RoomSnapshotView) => void): (() => void) | null {
  for (const { remotes } of roomsOf(roomId)) {
    if (remotes.room === null || remotes.room.isClosed) continue
    const stop = remotes.room.onChange(callback)
    tetherTo(stop, remotes.room)
    callback(remotes.snapshot())
    return stop
  }
  return null
}

/** The page's rooms still reachable; it forgets the others. */
function* liveRooms(): Generator<ClientRoomHandle> {
  for (const ref of rooms) {
    const room = ref.deref()
    if (room) yield room
    else rooms.delete(ref)
  }
}

function holdRoomOpen(handle: LocalParticipant, joining: Promise<LocalParticipant>): void {
  roomHolds.set(handle, joining)
}

function releaseRoom(handle: LocalParticipant): void {
  roomHolds.delete(handle)
}
