export { unorderedEventBody, presenceBody, orderedBody, trackFrameBody, MemberMessageBodies, PRESENCE_STREAM }

import { stringify } from '@brillout/json-serializer/stringify'
import { PublishBody, type OrderingInfo, type ServerBroadcastEnd } from 'telefunc/__internal'
import { assertIsNotBrowser } from '../../utils/assertIsNotBrowser.js'
import type { BinaryFrame } from '../../shared/binary.js'
import type {
  ParticipantStubNotice,
  RoomCtrlEnvelope,
  RoomDemandEvent,
  RoomDmEnvelope,
  RoomJoinedEvent,
  RoomPresenceEvent,
  RoomRosterEvent,
} from '../../shared/protocol.js'
import type { RoomDataEnvelope } from './protocol.js'
import { encodeLaneKey } from '../../backend/laneKey.js'
assertIsNotBrowser()

/** An event an instance originates, outside any lane's order, which a page never misses. */
function unorderedEventBody(
  event:
    | RoomCtrlEnvelope
    | RoomRosterEvent
    | RoomJoinedEvent
    | RoomDemandEvent
    | Exclude<ParticipantStubNotice, { __r: 'presence' | 'p-presence' }>,
): PublishBody {
  return PublishBody.from({
    payload: stringify(event),
    info: { seq: 0, timestamp: Date.now() },
    stream: null,
    lossy: false,
  })
}

/** A participant stub's notice of its own participant's presence. */
type OwnPresenceNotice = Extract<ParticipantStubNotice, { __r: 'p-presence' }>

/** The stream of a page's presence bodies, of which it holds at most one. */
const PRESENCE_STREAM: RoomPresenceEvent['__r'] = 'presence'

/** Presence, which a newer body replaces while no wire has taken it (the exchange sends
 *  none while one waits). A participant stub's notice of its own participant's presence
 *  goes on a stream of its own, named by its tag, so it never takes the place of the
 *  presence of the people it lists. */
function presenceBody(event: RoomPresenceEvent | OwnPresenceNotice): PublishBody {
  return PublishBody.from({
    payload: stringify(event),
    info: { seq: 0, timestamp: Date.now() },
    stream: event.__r,
    lossy: true,
  })
}

/** A message or an event as its lane carried it, which a page never misses: its room's
 *  `info.seq` stays whole. A retained one read for `to` alone ends no other page. */
function orderedBody(serialized: string, info: OrderingInfo, to?: ServerBroadcastEnd): PublishBody {
  return PublishBody.from({ payload: serialized, info, stream: null, lossy: false, to })
}

/** A track's frame as its lane carried it, in its track's stream. One published with
 *  `lossy: true` gives way to a newer lossy one of its track that no wire has taken; a
 *  plain one goes after the lossy one waiting before it. A retained one read for `to`
 *  alone replaces nothing another page holds. */
function trackFrameBody(
  frame: BinaryFrame,
  framed: Uint8Array,
  info: OrderingInfo,
  to?: ServerBroadcastEnd,
): PublishBody {
  const stream = encodeLaneKey({ kind: 'binary', member: frame.from, track: frame.track })
  return PublishBody.from({ payload: framed, info, stream, lossy: frame.lossy, to })
}

/** A member's message as its lane carried it, stamped, and without the
 *  stamp, each made once for every client. */
class MemberMessageBodies {
  private readonly serialized: string
  private readonly info: OrderingInfo
  /** What `serialized` encodes. */
  private readonly envelope: RoomDataEnvelope | RoomDmEnvelope
  private _stamped: PublishBody | null = null
  private _unstamped: PublishBody | null = null

  constructor({
    serialized,
    info,
    envelope,
  }: {
    serialized: string
    info: OrderingInfo
    envelope: RoomDataEnvelope | RoomDmEnvelope
  }) {
    this.serialized = serialized
    this.info = info
    this.envelope = envelope
  }

  stamped(): PublishBody {
    return (this._stamped ??= orderedBody(this.serialized, this.info))
  }

  unstamped(): PublishBody {
    return (this._unstamped ??= orderedBody(stringify(withoutStamp(this.envelope)), this.info))
  }
}

/** `envelope` without its sender's stamp. */
function withoutStamp({
  fromMeta,
  fromMetaSeq,
  fromIdentity,
  fromDisconnected,
  ...unstamped
}: RoomDataEnvelope | RoomDmEnvelope) {
  return unstamped
}
