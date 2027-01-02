// The page's side of a Room stub's channel: the channel a room's page and a lone
// participant share, each acked request with the reader of its answer, and the route of a
// DM. Every answer arrives as `unknown` and meets one reader here, which builds its value
// as it reads; a malformed one rejects its own request.
export { request, sendFrame, deliverDm }

import type { ChannelPublishAck, ClientBroadcast } from 'telefunc/__internal'
import type {
  RoomResult,
  ParticipantStubRequest,
  MemberMetaUpdate,
  RoomStubRequest,
  InboxMessage,
} from '../shared/protocol.js'
import { CLIENT_ROOM_BUG_MESSAGE, publishAck, roomResultValue } from '../shared/errors.js'
import type { ParticipantMeta } from '../types.js'
import { fieldsOf, metaOf, memberMetaUpdateOf, numberOf, textOf } from '../shared/readers.js'
import type { ClientParticipant } from './ClientParticipant.js'

/** A DM to `participant`, delivered; one whose sender awaits its answer is
 *  answered on `end`. A reply that can't be sent is reported, and the
 *  sender gets an error instead. */
function deliverDm(end: ClientBroadcast, participant: ClientParticipant, msg: InboxMessage): void {
  const { ackId } = msg
  if (ackId === undefined) return participant._deliverMessage(msg)
  const declare = (answer: RoomResult): RoomStubRequest => ({
    __r: 'dm-reply',
    ackId,
    reply: answer,
  })
  end._sendReply(
    participant._deliverMessageAck(msg).then(declare),
    declare({ ok: false, kind: 'error', code: 'INTERNAL', message: CLIENT_ROOM_BUG_MESSAGE }),
  )
}

/** A request a page sends on a room's or a participant's channel and awaits the answer
 *  of. A DM's reply is sent by `deliverDm()`, and presence at the page's tick: nothing
 *  answers either. */
type PageRequest = Exclude<RoomStubRequest | ParticipantStubRequest, { __r: 'dm-reply' | 'presence' }>

/** What the server answers each kind of request with: a join's member, a meta
 *  write's update, a publish's place. */
type RequestAnswers = {
  'req-join': { id: string; joinedAt: number; meta?: ParticipantMeta }
  'req-set-meta': MemberMetaUpdate
  'req-update-meta': MemberMetaUpdate
  'req-publish': ChannelPublishAck
  'req-leave': unknown
  'req-dm': unknown
  'req-private': unknown
}

/** Reads each kind's answer as the channel hands it over, which no type carries across the wire. */
const ANSWERS: { [Kind in PageRequest['__r']]: (value: unknown) => RequestAnswers[Kind] } = {
  'req-join': joinedMember,
  'req-set-meta': memberMetaUpdate,
  'req-update-meta': memberMetaUpdate,
  'req-publish': publishAck,
  'req-leave': (value) => value,
  'req-dm': (value) => value,
  'req-private': (value) => value,
}

/** An acked request, as the answer its kind gets, or the error it failed with. */
async function request<Kind extends PageRequest['__r']>(
  end: ClientBroadcast,
  req: PageRequest & { __r: Kind },
): Promise<RequestAnswers[Kind]> {
  return ANSWERS[req.__r](await roomResultValue(end._sendRequest(req)))
}

/** A frame of a member's track, up its stream, and its place. */
async function sendFrame(
  end: ClientBroadcast,
  framed: Uint8Array,
  stream: string,
  lossy: boolean,
): Promise<ChannelPublishAck> {
  return publishAck(await roomResultValue(end._publishBinaryUnreported(framed, stream, lossy)))
}

/** A join's answer: the member it made. */
function joinedMember(value: unknown): RequestAnswers['req-join'] {
  const fields = fieldsOf(value, "A join's answer")
  let meta: ParticipantMeta | undefined
  if (fields.meta !== undefined) meta = metaOf(fields.meta, "A joined member's meta")
  return {
    meta,
    id: textOf(fields.id, "A joined member's id"),
    joinedAt: numberOf(fields.joinedAt, "A joined member's time"),
  }
}

/** A meta write's answer: the member's meta at the write's seq, whole or as the write merged it
 *  (`RoomWrites.writeMetaInOrder()`). */
function memberMetaUpdate(value: unknown): MemberMetaUpdate {
  return memberMetaUpdateOf(fieldsOf(value, "A meta write's answer"))
}
