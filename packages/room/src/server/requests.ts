export {
  isRoomRequest,
  decodeRoomRequest,
  decodeRoomDeclaration,
  decodeRoomWantParts,
  decodeParticipantWantParts,
  decodeRoomPublish,
  decodeStubBinaryFrame,
  pageFrameMessage,
  decodeParticipantRequest,
  decodeParticipantFrame,
}
export type { RoomRequest, RoomDeclaration }

import { assertIsNotBrowser } from '../utils/assertIsNotBrowser.js'
import { ProtocolViolationError, utf8ByteLength } from 'telefunc/__internal'
import {
  EVERY_MEMBER,
  EVERY_TRACK,
  decodeBinaryFrame,
  decodeFrameMessage,
  isMemberId,
  isRoomTrack,
  type BinaryFrame,
  type BinaryWantChange,
} from '../shared/binary.js'
import { isRecord } from '../shared/arguments.js'
import { ROOM_PRESENCE_MAX_BYTES } from '../shared/constants.js'
import { isRoomErrorCode } from '../shared/RoomError.js'
import type {
  MemberWants,
  PresenceDeclaration,
  PresenceEntry,
  RoomResult,
  MemberMutationRequest,
  ParticipantStubRequest,
  RoomDataPublish,
  RoomStubRequest,
} from '../shared/protocol.js'
assertIsNotBrowser()

type RoomRequest = Extract<
  RoomStubRequest,
  { __r: 'req-join' | 'req-leave' | 'req-set-meta' | 'req-update-meta' | 'req-dm' | 'req-private' }
>

type RoomDeclaration = Exclude<RoomStubRequest, RoomRequest>

/** A member's meta, attributes and DM requests, by the API call each serves. */
const MEMBER_MUTATIONS = {
  'req-set-meta': 'setMeta',
  'req-update-meta': 'updateMeta',
  'req-dm': 'send',
  'req-private': 'sendPrivate',
} as const

/** A stub's client library sends only these shapes, so anything else comes from a broken
 *  or hostile peer and ends its connection. */
function malformed(what: string): never {
  throw new ProtocolViolationError(`malformed Room ${what}`)
}

function record(value: unknown, what: string): Record<string, unknown> {
  if (!isRecord(value)) malformed(what)
  return value
}

function text(value: unknown, what: string): string {
  if (typeof value !== 'string') malformed(what)
  return value
}

function memberId(value: unknown, what: string): string {
  if (!isMemberId(value)) malformed(what)
  return value
}

function flag(value: unknown, what: string): boolean {
  if (typeof value !== 'boolean') malformed(what)
  return value
}

function integer(value: unknown, what: string): number {
  if (typeof value !== 'number' || !Number.isSafeInteger(value)) malformed(what)
  return value
}

function optionalTrue(value: unknown, what: string): boolean {
  if (value !== undefined && value !== true) malformed(what)
  return value === true
}

/** A stub's requests and declarations share its channel: a request is tagged `req-`. */
function isRoomRequest(value: unknown): boolean {
  return isRecord(value) && typeof value.__r === 'string' && value.__r.startsWith('req-')
}

function decodeRoomRequest(value: unknown): RoomRequest {
  const req = record(value, 'request')
  if (isMemberMutation(req.__r)) {
    const id = memberId(req.id, MEMBER_MUTATIONS[req.__r])
    return { ...decodeMemberMutation(req.__r, req), id }
  }
  switch (req.__r) {
    case 'req-join':
      return {
        __r: 'req-join',
        reqId: integer(req.reqId, 'join'),
        meta: record(req.meta, 'join meta'),
        selfDelivery: flag(req.selfDelivery, 'join'),
      }
    case 'req-leave':
      return { __r: 'req-leave', id: memberId(req.id, 'leave') }
  }
  return malformed('request')
}

/** Whether `tag` is a member's meta, attributes, DM or package message request. */
function isMemberMutation(tag: unknown): tag is MemberMutationRequest['__r'] {
  return typeof tag === 'string' && Object.hasOwn(MEMBER_MUTATIONS, tag)
}

/** A declaration on a room or participant stub: an ack DM's reply, or the
 *  presence of the page's members. */
function decodeRoomDeclaration(value: unknown): RoomDeclaration {
  const decl = record(value, 'declaration')
  switch (decl.__r) {
    case 'dm-reply':
      return {
        __r: 'dm-reply',
        ackId: text(decl.ackId, 'DM reply'),
        reply: decodeDmReply(decl.reply),
      }
    case 'presence':
      return presenceDeclaration(decl)
  }
  return malformed('declaration')
}

function presenceDeclaration(decl: Record<string, unknown>): PresenceDeclaration {
  const entries = presenceEntries(decl.entries)
  if (decl.seq === undefined) return { __r: 'presence', entries }
  const seq = integer(decl.seq, 'presence')
  if (seq < 0) malformed('presence')
  return { __r: 'presence', entries, seq }
}

/** The client library sends no presence over `ROOM_PRESENCE_MAX_BYTES`. */
function presenceEntries(value: unknown): PresenceEntry[] {
  if (!Array.isArray(value)) malformed('presence')
  return value.map(presenceEntry)
}

function presenceEntry(entry: unknown): PresenceEntry {
  if (!Array.isArray(entry) || entry.length !== 2) malformed('presence')
  const [id, presence] = entry
  if (presence !== null) {
    if (typeof presence !== 'string') malformed('presence')
    if (utf8ByteLength(presence) > ROOM_PRESENCE_MAX_BYTES) malformed('presence')
  }
  return [memberId(id, 'presence'), presence]
}

/** A page's `RoomWantParts`, none before its first member, track or
 *  presence want: the members, the pairs as wants to turn on, and whose
 *  presence it wants, `null` for none. */
function decodeRoomWantParts(value: unknown): {
  members: Set<string>
  tracks: BinaryWantChange[]
  presence: MemberWants | null
} {
  if (value === undefined) return { members: new Set(), tracks: [], presence: null }
  const parts = record(value, 'want parts')
  if (!Array.isArray(parts.members) || !Array.isArray(parts.tracks)) malformed('want parts')
  const members = new Set<string>()
  for (const id of parts.members) members.add(memberId(id, 'want parts'))
  const tracks = parts.tracks.map((pair: unknown): BinaryWantChange => {
    if (!Array.isArray(pair) || pair.length !== 2) malformed('want parts')
    const [member, track] = pair
    if (member !== null && !isMemberId(member)) malformed('want parts')
    if (track !== null && !isRoomTrack(track)) malformed('want parts')
    return { member: member ?? EVERY_MEMBER, track: track ?? EVERY_TRACK, on: true }
  })
  return { members, tracks, presence: decodePresenceWants(parts.presence) }
}

/** A participant stub page's `ParticipantStubWantParts`, none before its first presence
 *  want: whose presence it wants, `null` for none. */
function decodeParticipantWantParts(value: unknown): MemberWants | null {
  if (value === undefined) return null
  return decodePresenceWants(record(value, 'want parts').presence)
}

/** The client library names presence members only while it wants some. */
function decodePresenceWants(value: unknown): MemberWants | null {
  if (value === undefined) return null
  if (value === true) return { all: true, members: new Set() }
  if (!Array.isArray(value) || value.length === 0) malformed('want parts')
  return { all: false, members: new Set(value.map((id: unknown) => memberId(id, 'want parts'))) }
}

/** A client-supplied reply, rebuilt field by field so no other key rides
 *  into the `dm-ack` envelope. */
function decodeDmReply(value: unknown): RoomResult {
  const reply = record(value, 'DM reply')
  if (reply.ok === true) return { ok: true, value: reply.value }
  if (reply.ok !== false) malformed('DM reply')
  if (reply.kind === 'abort') return { ok: false, kind: 'abort', abortValue: reply.abortValue }
  const message = text(reply.message, 'DM reply')
  if (reply.kind === 'error') {
    if (!isRoomErrorCode(reply.code)) malformed('DM reply')
    return { ok: false, kind: 'error', code: reply.code, message }
  }
  if (reply.kind !== 'shield' && reply.kind !== 'overflow') malformed('DM reply')
  return { ok: false, kind: reply.kind, message }
}

function decodeRoomPublish(value: unknown): RoomDataPublish {
  const publish = record(value, 'publish')
  if (publish.__r !== 'data') malformed('publish')
  const decoded: RoomDataPublish = {
    __r: 'data',
    from: memberId(publish.from, 'publish'),
    data: publish.data,
  }
  if (optionalTrue(publish.retain, 'publish retain')) decoded.retain = true
  return decoded
}

function decodeStubBinaryFrame(framed: Uint8Array): BinaryFrame {
  return decodeBinaryFrame(framed) ?? malformed('binary frame')
}

/** What a frame from a page shows its guards: its bytes, or a text frame's message. */
function pageFrameMessage(frame: BinaryFrame): unknown {
  if (!frame.text) return frame.payload
  try {
    return decodeFrameMessage(frame)
  } catch {
    return malformed('text frame')
  }
}

function decodeParticipantFrame(framed: Uint8Array, participantId: string): BinaryFrame {
  const frame = decodeStubBinaryFrame(framed)
  if (frame.from !== participantId) malformed('binary frame sender')
  return frame
}

function decodeParticipantRequest(value: unknown): ParticipantStubRequest {
  const req = record(value, 'participant request')
  if (isMemberMutation(req.__r)) return decodeMemberMutation(req.__r, req)
  switch (req.__r) {
    case 'req-publish': {
      const publish: Extract<ParticipantStubRequest, { __r: 'req-publish' }> = { __r: 'req-publish', data: req.data }
      if (optionalTrue(req.retain, 'publish retain')) publish.retain = true
      return publish
    }
    case 'req-leave':
      return { __r: 'req-leave' }
  }
  return malformed('participant request')
}

/** A member's meta, attributes, DM or package message request, as both stubs decode it; a
 *  Room stub's also names the acting member. */
function decodeMemberMutation(kind: MemberMutationRequest['__r'], req: Record<string, unknown>): MemberMutationRequest {
  switch (kind) {
    case 'req-set-meta':
      return { __r: 'req-set-meta', meta: record(req.meta, 'setMeta meta') }
    case 'req-update-meta':
      return { __r: 'req-update-meta', attrs: record(req.attrs, 'updateMeta meta') }
    case 'req-dm': {
      const dm: Extract<MemberMutationRequest, { __r: 'req-dm' }> = {
        __r: 'req-dm',
        to: text(req.to, 'send recipient'),
        data: req.data,
      }
      if (optionalTrue(req.ack, 'send ack')) dm.ack = true
      return dm
    }
    case 'req-private':
      return {
        __r: 'req-private',
        to: text(req.to, 'sendPrivate recipient'),
        field: text(req.field, 'sendPrivate field'),
        data: req.data,
      }
  }
}
