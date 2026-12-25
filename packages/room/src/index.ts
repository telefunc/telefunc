import './server.js'
export { roomConfig } from './server/common/config.js'
export type { RoomConfig } from './server/common/config.js'
// `Room` is both the statics object and the instance type: one export carries both meanings.
export { Room } from './server/lazyRoom.js'
export type { ParticipantInfo, RoomGuards } from './server/roomStatics.js'
export { RoomError } from './shared/RoomError.js'
export type { RoomErrorCode } from './shared/RoomError.js'
export type {
  RoomInfo,
  RoomOptions,
  RoomMeta,
  RoomGetOptions,
  JoinOptions,
  PublishOptions,
  ParticipantMeta,
  PresenceState,
  ParticipantPresence,
  ReadonlyMeta,
  LocalParticipant,
  RemoteParticipant,
  TrackDemand,
  Sender,
  SendGuard,
  PublishGuard,
  MetaGuard,
  PresenceGuard,
  JoinGuard,
  AfterPublishHook,
  AfterSendHook,
  AfterJoinHook,
  RoomSendReceipt,
  LeaveCause,
  ParticipantRef,
  BinaryFrameInfo,
  BinaryPublishOptions,
  RoomMessage,
  RoomSnapshotView,
} from './types.js'
