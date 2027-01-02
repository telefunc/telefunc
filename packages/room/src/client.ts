export type {
  Room,
  RoomInfo,
  RoomMeta,
  MetaUpdate,
  JoinOptions,
  UniqueJoinOptions,
  PublishOptions,
  ParticipantMeta,
  PresenceState,
  ParticipantPresence,
  ReadonlyMeta,
  LocalParticipant,
  RemoteParticipant,
  TrackDemand,
  Sender,
  RoomSendReceipt,
  BinaryFrameInfo,
  BinaryPublishOptions,
  RoomMessage,
  RoomSnapshotView,
} from './types.js'
export { RoomError } from './shared/RoomError.js'
export type { RoomErrorCode } from './shared/RoomError.js'

import { config } from 'telefunc/client'
import { SERIALIZER_PREFIX_ROOM_STEM } from './shared/constants.js'

// Keeps Room's client code out of the entry bundle: only a response whose
// text holds a Room prefix loads it.
config.extensions.push({
  name: 'room',
  lazyResponseTypes: {
    stem: SERIALIZER_PREFIX_ROOM_STEM,
    load: async () => (await import('./client/revivers.js')).roomTypes,
  },
})
