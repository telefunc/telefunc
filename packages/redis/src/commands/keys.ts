export {
  DEFAULT_PREFIX,
  assertKeyPrefix,
  broadcastSequenceKey,
  broadcastChannel,
  broadcastPublishKeys,
  headKey,
  incarnationKeysKey,
  revKey,
  cellIndexKey,
  cellValuesKey,
  cellVersionsKey,
  cellLapsesKey,
  orderKey,
  memberOrderKey,
  laneOrder,
  trackLanesKey,
  leftLanesKey,
  retainedKey,
  retainedLanesKey,
  retainedOwnersKey,
  retainedOfKey,
  retainedOfTrackKey,
  channelKey,
  commitRoute,
  keptKeys,
  broadcastKeptKeys,
  incarnationInvalidationChannel,
  directoryIndexKey,
  directoryTagsKey,
  expiringCellKey,
  directoryChecksKey,
  serverSignKey,
}
export type { CommitChannels, CommitRoute, KeptKeys, LaneOrder }

// Redis keys. Every per-room key shares `{rid}`, so a room is one Cluster slot.

import type { BroadcastRoute } from 'telefunc/__internal'
import type { CommitTarget, RoomPlaneKit, RoomSubscriptionSource } from '@telefunc/room/backend'

/** The channels a commit is published on: its lane's, and for a binary commit also the
 *  every-track channel of its member and the every-member channel of its track. */
type CommitChannels = { lane: string; everyTrack: string | null; everyMember: string | null }
/** A commit's lane key and the channels it is published on. */
type CommitRoute = { laneKey: string; channels: CommitChannels }

/** The two lists of a lane's kept messages (`KEEP_LUA`). They aren't in an incarnation's
 *  manifest: they expire by themselves. */
type KeptKeys = [recent: string, older: string]

/** Where a lane's order record is: `key`, or its `field` where that is a member's hash. */
type LaneOrder = { key: string; field: string | null }

const DEFAULT_PREFIX = 'tf:'

/** Builders take the prefix as checked here, once: a `{` would open a hash tag of its own. */
function assertKeyPrefix(prefix: string): void {
  if (prefix.includes('{')) throw new Error("installRedis(): the prefix must not contain '{'")
  // The directory's hash tag holds it encoded (`hashTag`), and a string
  // that isn't well formed has no encoding.
  if (!prefix.isWellFormed()) {
    throw new Error('installRedis(): the prefix must be a well-formed string')
  }
}
/** The hash tag of `text`, encoded: a Redis hash tag ends at the first `}`, so a `}` in a
 *  room id, a broadcast key or the prefix can't end it early, and one logical name can't
 *  be split across slots or share another's. */
function hashTag(text: string): string {
  return `{${encodeURIComponent(text)}}`
}
/** An empty tag would hash the whole name instead. */
function broadcastTag(key: string): string {
  if (key === '') return '{_}:empty'
  return hashTag(key)
}
/** A server's sign of life (`ServerSigns.ts`), in one slot with the others'. */
function serverSignKey(prefix: string, server: string): string {
  return `${prefix}{servers}:${server}`
}
function broadcastSequenceKey(prefix: string, key: string): string {
  return sequenceKeyOf(prefix, broadcastTag(key))
}
function broadcastChannel(prefix: string, route: BroadcastRoute): string {
  return channelOf(prefix, route.kind, broadcastTag(route.key))
}
/** A publish's keys, from one encoding of its key: the key's order record, its kind's
 *  channel, and the lists that keep it. */
function broadcastPublishKeys(prefix: string, { key, kind }: BroadcastRoute): string[] {
  const tag = broadcastTag(key)
  return [sequenceKeyOf(prefix, tag), channelOf(prefix, kind, tag), ...keptKeysOf(prefix, kind, tag)]
}
function sequenceKeyOf(prefix: string, tag: string): string {
  return `${prefix}seq:${tag}`
}
function channelOf(prefix: string, kind: BroadcastRoute['kind'], tag: string): string {
  let kindTag = 'b'
  if (kind === 'text') kindTag = 't'
  return `${prefix}${kindTag}:${tag}`
}
function broadcastKeptKeys(prefix: string, { key, kind }: BroadcastRoute): KeptKeys {
  return keptKeysOf(prefix, kind, broadcastTag(key))
}
function keptKeysOf(prefix: string, kind: BroadcastRoute['kind'], tag: string): KeptKeys {
  return [`${prefix}kept:${kind}:${tag}`, `${prefix}kept-older:${kind}:${tag}`]
}

function roomTag(prefix: string, roomId: string): string {
  return `${prefix}room:${hashTag(roomId)}`
}
function headKey(prefix: string, roomId: string): string {
  return `${roomTag(prefix, roomId)}:head`
}
function incarnationPrefix(prefix: string, roomId: string, inc: string): string {
  return `${roomTag(prefix, roomId)}:g:${inc}`
}
function incarnationKeysKey(prefix: string, roomId: string, inc: string): string {
  return `${incarnationPrefix(prefix, roomId, inc)}:keys`
}
function revKey(prefix: string, roomId: string, inc: string): string {
  return `${incarnationPrefix(prefix, roomId, inc)}:rev`
}
/** The incarnation's cell keys, all at score 0, so a prefix read is a lexicographic range. */
function cellIndexKey(prefix: string, roomId: string, inc: string): string {
  return `${incarnationPrefix(prefix, roomId, inc)}:cells`
}
/** Each cell's bytes, by its key. */
function cellValuesKey(prefix: string, roomId: string, inc: string): string {
  return `${incarnationPrefix(prefix, roomId, inc)}:values`
}
/** Each cell's version, by its key. */
function cellVersionsKey(prefix: string, roomId: string, inc: string): string {
  return `${incarnationPrefix(prefix, roomId, inc)}:versions`
}
/** Each cell's lapse, by its key: the authority time it lapses at, or '' for a cell
 *  written with no `lapsesInMs`. A field for every cell keeps this hash there whenever
 *  the values are: a script of a slot that migrates is asked to the importing node only
 *  while it finds all of its keys there. */
function cellLapsesKey(prefix: string, roomId: string, inc: string): string {
  return `${incarnationPrefix(prefix, roomId, inc)}:lapses`
}
/** An expiring cell's bytes, under a TTL of its own, so Redis deletes it. It isn't in the
 *  incarnation's manifest: it expires by itself. */
function expiringCellKey(prefix: string, roomId: string, inc: string, cellKey: string): string {
  return `${incarnationPrefix(prefix, roomId, inc)}:x:${cellKey}`
}
function orderKey(prefix: string, roomId: string, inc: string, laneKey: string): string {
  return `${incarnationPrefix(prefix, roomId, inc)}:o:${laneKey}`
}
/** The order of one member's inbox and binary lanes, by lane key. */
function memberOrderKey(prefix: string, roomId: string, inc: string, member: string): string {
  return `${incarnationPrefix(prefix, roomId, inc)}:om:${encodeURIComponent(member)}`
}
function laneOrder(prefix: string, source: RoomSubscriptionSource, laneKey: string): LaneOrder {
  const { roomId, inc, lane } = source
  if (lane.kind !== 'inbox' && lane.kind !== 'binary') {
    return { key: orderKey(prefix, roomId, inc, laneKey), field: null }
  }
  return { key: memberOrderKey(prefix, roomId, inc, lane.member), field: laneKey }
}
/** The keys of one track's binary lanes that have a commit. */
function trackLanesKey(prefix: string, roomId: string, inc: string, track: string): string {
  return `${incarnationPrefix(prefix, roomId, inc)}:lt:${encodeURIComponent(track)}`
}
/** The binary lanes of who left, by when Redis has dropped their messages. */
function leftLanesKey(prefix: string, roomId: string, inc: string): string {
  return `${incarnationPrefix(prefix, roomId, inc)}:left`
}
function retainedKey(prefix: string, roomId: string, inc: string, laneKey: string): string {
  return `${incarnationPrefix(prefix, roomId, inc)}:rt:${laneKey}`
}
/** The lane keys of the incarnation's retained frames. */
function retainedLanesKey(prefix: string, roomId: string, inc: string): string {
  return `${incarnationPrefix(prefix, roomId, inc)}:rtl`
}
/** The member each retained frame of a lane other than a binary one is from, by lane key. */
function retainedOwnersKey(prefix: string, roomId: string, inc: string): string {
  return `${incarnationPrefix(prefix, roomId, inc)}:rt-owners`
}
/** The lane keys of one member's retained binary frames. */
function retainedOfKey(prefix: string, roomId: string, inc: string, member: string): string {
  return `${incarnationPrefix(prefix, roomId, inc)}:rtm:${encodeURIComponent(member)}`
}
/** The lane keys of one track's retained binary frames. */
function retainedOfTrackKey(prefix: string, roomId: string, inc: string, track: string): string {
  return `${incarnationPrefix(prefix, roomId, inc)}:rtt:${encodeURIComponent(track)}`
}
function keptKeys(prefix: string, roomId: string, inc: string, laneKey: string): KeptKeys {
  const incarnation = incarnationPrefix(prefix, roomId, inc)
  return [`${incarnation}:kept:${laneKey}`, `${incarnation}:kept-older:${laneKey}`]
}
function channelKey(prefix: string, roomId: string, inc: string, laneKey: string): string {
  return channelsPrefix(prefix, roomId, inc) + laneKey
}
function commitRoute(prefix: string, target: CommitTarget, kit: RoomPlaneKit): CommitRoute {
  const { roomId, inc, lane } = target
  const laneKey = kit.encodeLaneKey(lane)
  const channels = channelsPrefix(prefix, roomId, inc)
  let everyTrack: string | null = null
  let everyMember: string | null = null
  if (lane.kind === 'binary') {
    everyTrack = channels + kit.everyTrackLaneKey(lane.member)
    everyMember = channels + kit.everyMemberLaneKey(lane.track)
  }
  return { laneKey, channels: { lane: channels + laneKey, everyTrack, everyMember } }
}
/** What every lane channel of an incarnation starts with. */
function channelsPrefix(prefix: string, roomId: string, inc: string): string {
  return `${roomTag(prefix, roomId)}:ch:${inc}:`
}
function incarnationInvalidationChannel(prefix: string, roomId: string, inc: string): string {
  return `${roomTag(prefix, roomId)}:invalidate:${inc}`
}
/** The directory's keys share their own tag so the tag-guarded delete stays one slot
 *  under Cluster; two prefixes have two tags. */
function directoryPrefix(prefix: string): string {
  return `${prefix}room-dir:${hashTag(`${prefix}dir`)}`
}
function directoryIndexKey(prefix: string): string {
  return `${directoryPrefix(prefix)}:index`
}
function directoryTagsKey(prefix: string): string {
  return `${directoryPrefix(prefix)}:tags`
}
/** Each listed room scored by when it is due, if ever. */
function directoryChecksKey(prefix: string): string {
  return `${directoryPrefix(prefix)}:checks`
}
