// Every add-on: Room (`@telefunc/room`), `@telefunc/rxjs`, `@telefunc/redis` and `@telefunc/live`.
export type { TELEFUNC_SHIELDS } from '../shared/transformer/shields/compiler/shieldKey.js'
export { CHECKED_BY_TYPES, type CheckedByTypes, ValueShield } from './shield/ValueShield.js'
export type { OrderingInfo } from '../../wire-protocol/backend/driverOrdering.js'
export { tetherTo, untether } from '../../utils/wrapProxy.js'
export { invokeChannelListener, soleAnswer } from './context/invokeWithoutContext.js'
export { withoutContext } from './context/getContext.js'
export { handleCallbackBug } from './runTelefunc/validateTelefunctionError.js'
export { isPeerGone } from './runTelefunc/isPeerGone.js'
export { hostLocal } from '../../wire-protocol/channel/server/ChannelMux.js'
export { ownSchema } from './shield/schema/assertSchema.js'
export type { SchemaFor, SchemaOptions, SchemaValue } from './shield/schema/StandardSchema.js'
export { checkMessage, checkSyncSchema, throwValidationError } from './shield/checkMessage.js'
export { checkSchema } from './shield/checkCall.js'
export { reconnectWindow } from './serverConfig.js'
export { MAX_CHANNELS_PER_CONNECTION, PUBLISH_HOLD_BYTES } from '../../wire-protocol/constants.js'
export { MemoryAccount, PublishBody } from '../../wire-protocol/channel/server/channelMemory.js'
import { channelMemory } from '../../wire-protocol/channel/server/channelMemory.js'
/** What a frame of `bytes` holds while it waits in memory. */
export const heldFrameBytes = channelMemory.heldFrameBytes
export type { QueueMemory } from '../../wire-protocol/channel/channelMessages.js'

// Utilities the add-ons share with core.
export { createDeferred, type Deferred } from '../../utils/createDeferred.js'
export { Fifo } from '../../utils/Fifo.js'
export { TWO_ANSWERS } from '../../wire-protocol/channel/listenerAnswer.js'
export { getGlobalObject } from '../../utils/getGlobalObject.js'
export { getOrCreate } from '../../utils/getOrCreate.js'
export { isObject } from '../../utils/isObject.js'
export { isPromise } from '../../utils/isPromise.js'
export { Listeners } from '../../utils/Listeners.js'
export { markHandled } from '../../utils/markHandled.js'
export { nextTurn } from '../../wire-protocol/flowControl/macrotaskYield.js'
export { Tick } from '../../utils/Tick.js'
export { unrefTimer } from '../../utils/unrefTimer.js'
export { raceTimeout } from '../../utils/raceTimeout.js'
export { utf8ByteLength } from '../../utils/utf8ByteLength.js'

// An add-on that drives a page's channel ends: Room's stubs and its client.
export type { ClientBroadcast } from '../../client/__internal.js'
export type { BroadcastEndOwner, ServerBroadcastEnd } from '../../wire-protocol/channel/server/ServerBroadcastEnd.js'
export type { BroadcastKind } from '../../wire-protocol/wire/payloads.js'
export type { ChannelPublishAck, ChannelPublishInfo } from '../../wire-protocol/channel/channel.js'

export { isLossy, publishedData } from '../../wire-protocol/channel/broadcastPayload.js'
export { isChannelOverflowError } from '../../wire-protocol/channel/channelErrors.js'
export { assertNoPrototypeKey, parsePeerText } from '../../wire-protocol/wire/peerText.js'
export { ProtocolViolationError, assertProtocol } from '../../wire-protocol/wire/protocolViolation.js'

// A backend: one `installBackend` installs (`@telefunc/redis`, a test's),
// and the drivers of a plane (Room's).
export type {
  BackendListener,
  BackendPayload,
  BackendReceiver,
  BroadcastDriver,
  BroadcastPayload,
  BroadcastRoute,
  PlaneKey,
  PublishResult,
  SubscriptionDriver,
} from '../../wire-protocol/backend/driver.js'
export { DriverAttempt, planeKey, servePlane } from '../../wire-protocol/backend/driver.js'
export { installBackend, backendPlane, type PlaneDefinition } from '../../wire-protocol/backend/install.js'
export { BackendError, NotRunError, unansweredWrite } from '../../wire-protocol/backend/BackendError.js'
export { WaitingBytes } from '../../wire-protocol/backend/WaitingBytes.js'
export { Outage, RETRY_DELAY_MIN_MS, RETRY_DELAY_MAX_MS } from '../../wire-protocol/backend/Outage.js'
export { HeardSenders, type MessageId } from '../../wire-protocol/backend/HeardSenders.js'
export type { BackendSubscription, SourceRules } from '../../wire-protocol/backend/SharedSubscriptions.js'
export { SharedSubscriptions } from '../../wire-protocol/backend/SharedSubscriptions.js'
export { assertDriverOrdering, isOrdering, nextOrdering } from '../../wire-protocol/backend/driverOrdering.js'
export { getBroadcastConfig } from './serverConfig.js'
export { reportBroadcastDeliveryLost } from '../../wire-protocol/backend/reportBroadcastDeliveryLost.js'
export { MemoryBackend } from '../../wire-protocol/backend/MemoryBackend.js'
export {
  addSubscriber,
  removeSubscriber,
  deliverTo,
  type Subscribers,
} from '../../wire-protocol/backend/memorySubscribers.js'
export { isCloudflareWorkers } from '../../utils/isCloudflareWorkers.js'
export { ChannelOverflowError } from '../../wire-protocol/channel/channelErrors.js'

// An add-on that sends messages of its own over the installed Broadcast, or over a transport the app gives it:
// `@telefunc/live`'s changes.
export { getBroadcastPlane, transportBroadcastPlane } from '../../wire-protocol/backend/install.js'
export type { BroadcastPlane } from '../../wire-protocol/backend/BroadcastPlane.js'

// A Cloudflare extension: Room's session and authority Durable Objects.
export {
  registerCloudflareExtension,
  serveCloudflarePlane,
  currentCloudflareMember,
  currentCloudflareHostKey,
  extensionStub,
  CLOUDFLARE_BUCKETS,
} from '../../wire-protocol/adapter/cloudflare/extensions.js'
export type {
  CloudflareExtensionKit,
  CloudflareMember,
  CloudflarePlaneKit,
  CloudflareRegions,
  MemberPlacement,
  ServerEnd,
  TelefuncExtensionNamespace,
} from '../../wire-protocol/adapter/cloudflare/extensions.js'
export type {
  BroadcastDelivery,
  TelefuncExtensionStub,
} from '../../wire-protocol/adapter/cloudflare/linkProtocol.js'
export type { Place } from '../../wire-protocol/adapter/cloudflare/KeptMessages.js'
export { viewedInvoke } from '../../wire-protocol/adapter/cloudflare/Links.js'
export type { CallOptions, Invoke, LinkTarget } from '../../wire-protocol/adapter/cloudflare/Links.js'
export {
  CLOUDFLARE_RETRY_WINDOW_MS,
  isAway,
  CallNotSent,
} from '../../wire-protocol/adapter/cloudflare/transientRetry.js'
export {
  blobColumn,
  integerColumn,
  nullableIntegerColumn,
  nullableTextColumn,
  textColumn,
} from '../../wire-protocol/adapter/cloudflare/sqlStorage.js'
export type {
  DurableStorage,
  SqlCursor,
  SqlRow,
  SqlStore,
} from '../../wire-protocol/adapter/cloudflare/sqlStorage.js'
export { SequenceBlocks } from '../../wire-protocol/adapter/cloudflare/SequenceBlocks.js'
