import './server.js'
export { roomConfig } from './server/common/config.js'
export type { RoomConfig } from './server/common/config.js'
// `Room` is both the statics object and the instance type: one export carries both meanings.
export { Room } from './server/lazyRoom.js'
export type { ParticipantInfo } from './server/roomStatics.js'
export { RoomError } from './shared/RoomError.js'
export type { RoomErrorCode } from './shared/RoomError.js'
export type {
  RoomInfo,
  RoomOptions,
  GetOrCreateOptions,
  OptionsArgument,
  RoomMeta,
  MetaUpdate,
  RoomGetOptions,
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
  RoomPermissions,
  JoinRule,
  PublishRule,
  SendRule,
  MetaRule,
  PresenceRule,
  AfterPublishHook,
  AfterSendHook,
  AfterJoinHook,
  RoomSendReceipt,
  ParticipantRef,
  BinaryFrameInfo,
  BinaryPublishOptions,
  RoomMessage,
  RoomSnapshotView,
} from './types.js'
