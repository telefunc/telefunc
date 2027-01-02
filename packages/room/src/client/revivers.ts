export { roomTypes }

import type { ClientReviverContext, ReviverType, TypeContract } from 'telefunc/client'
import { ClientRoom } from './room.js'
import { LoneMember } from './LoneMember.js'
import type { LocalParticipant, RemoteParticipant } from '../types.js'
import type {
  ParticipantStubMetadata,
  ParticipantStubNotice,
  RemoteParticipantMetadata,
  RoomDataPublish,
  RoomSnapshotMetadata,
} from '../shared/protocol.js'
import type { ClientRoomEvent } from './ClientRoomHandle.js'
import { assert } from '../utils/assert.js'
import type { ClientBroadcast } from 'telefunc/__internal'
import {
  SERIALIZER_PREFIX_ROOM,
  SERIALIZER_PREFIX_ROOM_PARTICIPANT,
  SERIALIZER_PREFIX_ROOM_REMOTE,
} from '../shared/constants.js'

type RoomReviverContract = TypeContract<never, ClientRoom, RoomSnapshotMetadata>
type RoomParticipantReviverContract = TypeContract<never, LocalParticipant, ParticipantStubMetadata>
type RoomRemoteReviverContract = TypeContract<never, RemoteParticipant, RemoteParticipantMetadata>
type ChannelMetadata = { channelId: string; roomId: string; maxFrameBytes?: number }

const roomReviver = channelReviver<RoomReviverContract, ClientRoomEvent, RoomDataPublish>(
  SERIALIZER_PREFIX_ROOM,
  (end, metadata) => new ClientRoom({ end, snapshot: metadata }),
)

const roomParticipantReviver = channelReviver<RoomParticipantReviverContract, ParticipantStubNotice, never>(
  SERIALIZER_PREFIX_ROOM_PARTICIPANT,
  (end, metadata) => new LoneMember({ end, metadata }).participant,
)

/** Bound to the live `ClientRoom` the parser revived first, so
 *  `room.getParticipant(m.id) === m` while the member is in it, and
 *  sharing its lifecycle. */
const roomRemoteReviver: ReviverType<RoomRemoteReviverContract, ClientReviverContext> = {
  prefix: SERIALIZER_PREFIX_ROOM_REMOTE,
  revive(metadata, context) {
    assert(metadata.room instanceof ClientRoom)
    const room = metadata.room
    // `room` is core's tether proxy over the room (`wrapProxy`): a read
    // goes through to it, an identity doesn't.
    const remote = room._remotes.fromSnapshot(metadata)
    context.shareLifecycle(remote, room)
    return {
      value: remote,
      close() {},
      abort() {},
    }
  },
}

const roomTypes = [roomReviver, roomParticipantReviver, roomRemoteReviver]

/** The reviver of a value that holds its own Broadcast channel to the
 *  server, which its close and abort end. */
function channelReviver<Contract extends TypeContract<never, unknown, ChannelMetadata>, Receive, Publish>(
  prefix: string,
  create: (end: ClientBroadcast<Receive, Publish>, metadata: Contract['metadata']) => Contract['result'],
): ReviverType<Contract, ClientReviverContext> {
  return {
    prefix,
    revive(metadata, context) {
      const end = context.createBroadcastChannel<Receive, Publish>({
        channelId: metadata.channelId,
        key: metadata.roomId,
        maxFrameBytes: metadata.maxFrameBytes,
      })
      return {
        value: create(end, metadata),
        async close() {
          await end.close()
        },
        abort(abortError) {
          end.abort(abortError.abortValue, abortError.message)
        },
        onEnd(callback) {
          end.onClose(callback)
        },
      }
    },
  }
}
