export {
  REDIS_DELIVERY_FENCE_BYTE,
  REDIS_DELIVERY_FENCE_TOKEN_LENGTH,
  LANE_PAGE_SIZE,
  REDIS_COMMANDS,
  assertCommittable,
  PUBLISH_MAX_BYTES,
}
export type { CommitInput, Invocation, KeptAfter, KeptLane, RedisCommand, RedisWrite }

// Every Lua script and the one command table that registers and invokes them.

import type { BroadcastRoute } from 'telefunc/__internal'
import { ChannelOverflowError, isObject, publishedData } from 'telefunc/__internal'
import type {
  CellCount,
  CellCounter,
  CellSelection,
  CellsBeside,
  CellsExchange,
  CellsExchangeResult,
  HeadExchangeResult,
  HeadExpectation,
  HeadNext,
  LaneId,
  OperationWrites,
  RoomHead,
  RoomSubscriptionSource,
  CellsRead,
  CheckIn,
  CheckedIn,
  ExpiringCellsRead,
  RequiredCells,
  RoomPlaneKit,
  StaleCommit,
  StaleIncarnation,
} from '@telefunc/room/backend'
import { assert } from '../assert.js'
import { scriptOf, type StoreScript } from '../connection/ioredis.js'
import { keptMsMax, type Keep } from '../sending/KeepBudget.js'
import {
  WORD,
  ID_BYTES,
  COMMIT_BYTES,
  ID_AT,
  PREV_AT,
  SIZE_AT,
  HEADER_BYTES,
  LANE,
  BROADCAST,
} from '../ordering/orderLayout.js'
import type { OutgoingMessage } from '../ordering/messageId.js'
import { bytes, bytesList, eachPair, eachTriple, json, list, number, text, texts, twoOf } from './replies.js'
import {
  decodeBroadcastOrder,
  decodeCommit,
  decodeLaneOrder,
  laneWhere,
  type Commit,
  type LaneRecord,
  type StartRead,
  type Starts,
} from '../ordering/orderRecord.js'
import {
  broadcastPublishKeys,
  broadcastSequenceKey,
  cellIndexKey,
  cellValuesKey,
  cellVersionsKey,
  cellLapsesKey,
  directoryChecksKey,
  directoryIndexKey,
  directoryTagsKey,
  serverSignKey,
  expiringCellKey,
  incarnationInvalidationChannel,
  incarnationKeysKey,
  headKey,
  keptKeys,
  laneOrder,
  memberOrderKey,
  orderKey,
  retainedKey,
  retainedLanesKey,
  retainedOwnersKey,
  retainedOfKey,
  retainedOfTrackKey,
  revKey,
  trackLanesKey,
  leftLanesKey,
  type CommitChannels,
  type KeptKeys,
} from './keys.js'

const REDIS_DELIVERY_FENCE_BYTE = 0xff
/** A fence token is a UUID. */
const REDIS_DELIVERY_FENCE_TOKEN_LENGTH = 36
/** What a start read's, a leave's or an incarnation drop's page holds, as a SCAN count. */
const LANE_PAGE_SIZE = 1024
/** Telefunc's ceiling on what an app publishes in one message, whatever Redis's limits
 *  are set to. Over it, a Redis at its defaults closes the subscriber: its allocator
 *  rounds the buffer up to the default pubsub limit, 32 MiB. */
const PUBLISH_MAX_BYTES = 28 * 1024 * 1024
/** The most a Room message carries beside its data (its sender's meta, a track and its
 *  meta): with Telefunc's own framing, under the 8122 bytes past `PUBLISH_MAX_BYTES` that
 *  a Redis 7.4 at its defaults delivered at the least. */
const ROOM_FRAMING_MAX_BYTES = 6 * 1024
/** How long Redis keeps a head that lapsed open, as long as a closed head's
 *  tombstone lasts: a start read past an outage still tells its incarnation
 *  lapsed from lost (`ROOM_START_LUA`). */
const HEAD_KEPT_PAST_LAPSE_MS = 60_000
/** How many incarnations a head remembers ended before its own, newest first: a start
 *  read past an outage in which the room was closed and created again more times than
 *  that reports its lanes closed, as after Redis lost its data. */
const HEAD_ENDED_MAX = 8

// A write script checks each call it may make past its first write before that write, as
// Redis 7 and later can without making it: one the user's ACL refuses is made there, so
// Redis answers with its own refusal and nothing is written. Redis 6 can't check, and its
// scripts can't undo a write, so the guide asks a restricted user for Redis 7.
const allowedCall = (args: string) =>
  `if redis.acl_check_cmd and not redis.acl_check_cmd(${args}) then redis.call(${args}) end`
const ALLOWED_LUA = `
local function tf_allowed(...)
  ${allowedCall('...')}
end
`

/** What a write script expects a key of its call to hold: the type Telefunc keeps there. */
type Hold = 'string' | 'hash' | 'list' | 'set' | 'zset'

// A write script can't undo a write, so before its first one it checks what a later call
// of it could fail on: that each key holds the type Telefunc keeps there, and that each
// value it decodes or adds to is one Telefunc writes.
// - A key's first command, made before the first write, is the key's check
//   (`heldCallLua`): Redis answers WRONGTYPE there, before anything is written. A key
//   the script first reaches past its first write gets a TYPE before it
//   (`holdsCheckLua`), on the calls that reach it.
// - Each check is Lua at its place, with its message built inside its refusal: a call
//   that isn't refused defines no function and builds no message for one.
// A refusal starts its reply with TFNOTRUN, which nothing else puts at the start of one
// (a Lua error's text comes after `ERR`), so the backend knows the command never ran.

const TF_MAX_INTEGER = Number.MAX_SAFE_INTEGER

/** Lua that refuses the call: `word`, then `detail`, a Lua string
 *  expression only the refusal evaluates. */
function refuseLua(word: 'WRONGTYPE' | 'ERR', detail: string): string {
  return `error({ err = 'TFNOTRUN ${word} ' .. ${detail} })`
}

/** Lua that refuses where the key `key` names holds a type other than `holds`. */
function holdsCheckLua(key: string, holds: Hold): string {
  const detail = `${key} .. ' holds a ' .. held .. ' where Telefunc keeps a ${holds}'`
  return `do
  local held = redis.call('TYPE', ${key}).ok
  if held ~= 'none' and held ~= '${holds}' then ${refuseLua('WRONGTYPE', detail)} end
end`
}

const LOCAL_PREFIX = /^local /

/** Lua that makes `call`, the first command on the key `key` names, with its
 *  arguments as Lua expressions, by `redis.pcall` into `target` (a Lua name, `local`
 *  or not): WRONGTYPE refuses with `holdsCheckLua`'s words. Any other error reply is
 *  raised as it came, so an ACL's refusal reads as Redis wrote it. */
function heldCallLua(target: string, holds: Hold, call: string, key: string): string {
  const reply = target.replace(LOCAL_PREFIX, '')
  return `${target} = redis.pcall(${call})
if type(${reply}) == 'table' and ${reply}.err then
  if string.sub(${reply}.err, 1, 10) == 'WRONGTYPE ' then ${holdsCheckLua(key, holds)} end
  error(${reply})
end`
}

/** Lua that declares `name`, the table `raw` decodes to, refused where `raw` isn't the
 *  JSON Telefunc writes; `what` is a Lua string expression. */
function jsonLua(name: string, raw: string, what: string): string {
  return `local ${name}_decoded, ${name} = pcall(cjson.decode, ${raw})
if not ${name}_decoded or type(${name}) ~= 'table' then ${refuseLua('ERR', `${what} .. " isn't the JSON Telefunc writes"`)} end`
}

/** Lua that refuses where `value`, a Lua name, isn't a finite number;
 *  `what` is a Lua string expression. */
function numberLua(value: string, what: string): string {
  return `if type(${value}) ~= 'number' or ${value} ~= ${value} or ${value} == math.huge or ${value} == -math.huge then
  ${refuseLua('ERR', `${what} .. " isn't a number Telefunc writes"`)}
end`
}

/** Lua that declares `name`, whether the lapse `raw` (a Lua name holding a cell's
 *  field of the lapses hash, or false) is past `now`: a cell written with no lapse
 *  holds '' there, and never lapses. Refused where `raw` is no number Telefunc writes;
 *  `what` is a Lua string expression. */
function lapsedLua(name: string, raw: string, now: string, what: string): string {
  return `local ${name} = false
if ${raw} and ${raw} ~= '' then
  local lapses_at = tonumber(${raw})
  ${numberLua('lapses_at', what)}
  ${name} = lapses_at < ${now}
end`
}

/** Lua that refuses where `value`, a Lua name, isn't an integer within ±2^53;
 *  `what` is a Lua string expression. */
function integerLua(value: string, what: string): string {
  const outside = `${value} ~= math.floor(${value}) or ${value} < -${TF_MAX_INTEGER} or ${value} > ${TF_MAX_INTEGER}`
  return `if type(${value}) ~= 'number' or ${outside} then
  ${refuseLua('ERR', `${what} .. " isn't an integer Telefunc writes"`)}
end`
}

/** Lua that refuses where the key `key` names, which INCR counts, holds no count it can
 *  add one to. As the key's first command, its GET is the key's check. */
function incrementableLua(key: string): string {
  return `do
  ${heldCallLua('local count', 'string', `'GET', ${key}`, key)}
  if count and not (string.match(count, '^%-?%d+$') and tonumber(count) < ${TF_MAX_INTEGER}) then
    ${refuseLua('ERR', `${key} .. " holds no count Telefunc writes"`)}
  end
end`
}

/** Lua that refuses where the counter cell `key` of the hash `valuesKey`, changed by
 *  `delta` (a Lua name), holds no count that stays an integer. As the hash's first
 *  command, its HGET is the hash's check. What it read goes to `tf_checked`, so the count
 *  (`tf_count`) doesn't read and decode the cell again. */
function countableLua(valuesKey: string, key: string, delta: string): string {
  return `${integerLua(delta, `'the change of counter ' .. ${key}`)}
${heldCallLua('local raw', 'hash', `'HGET', ${valuesKey}, ${key}`, valuesKey)}
local checked = {}
if raw then
  ${jsonLua('counter', 'raw', `'counter ' .. ${key}`)}
  local value = counter.value
  ${integerLua('value', `'counter ' .. ${key}`)}
  local changed = value + ${delta}
  ${integerLua('changed', `'counter ' .. ${key} .. ' changed by ' .. ${delta}`)}
  checked.counter = counter
end
tf_checked[${key}] = checked`
}

// Authority time in ms from Redis TIME's [sec, µs] pair, never from the caller.
const msOfTime = (time: string) => `tonumber(${time}[1]) * 1000 + math.floor(tonumber(${time}[2]) / 1000)`
const NOW_LUA = `
local function tf_now()
  local t = redis.call('TIME')
  return ${msOfTime('t')}
end
`

/** Lua that reads the head at the key `key` names into `local raw_head`: a write
 *  script's first command on its head. */
function headReadLua(key: string): string {
  return heldCallLua('local raw_head', 'string', `'GET', ${key}`, key)
}

const HEAD_PRELUDE = `${NOW_LUA}
-- The head raw that key gave, lapsed or not.
local function tf_head(raw, key)
  if not raw then return nil end
  ${jsonLua('h', 'raw', 'key')}
  local exp = h.exp
  if exp ~= nil then ${numberLua('exp', `key .. "'s expiry"`)} end
  return h
end
-- The head h, treating a logically-lapsed head as absent (a lapsed tombstone reopens the absence epoch); the PX backstop
-- only reclaims memory, it is never what makes it invisible.
local function tf_live(h, now)
  if h and h.exp ~= nil and h.exp <= now then return nil end
  return h
end
local function tf_live_head(raw, key, now)
  return tf_live(tf_head(raw, key), now)
end
`

// The ordering frame orderingFrame.ts reads: four u32 big-endian words, the commit's id
// and its lane predecessor's, the header length, then the payload.
const u64Words = (n: string) => `math.floor(${n} / 4294967296), ${n} % 4294967296`
const REDIS_ORDERING_FRAME_LUA = `
local function tf_u64(n)
  return struct.pack('>I4I4', ${u64Words('n')})
end
local function tf_ordering_frame(seq, ts, id, prev, payload)
  return tf_u64(seq) .. tf_u64(ts) .. id .. prev .. string.char(${HEADER_BYTES}) .. payload
end
`

// A Room lane counts its commits. A Broadcast key also counts both kinds together.
// Each keeps its last id and last reliable commit, all zero for none. Refuse an invalid
// record or a count past the last safe integer before the first write.
const orderRefusal = (key: string) =>
  refuseLua('ERR', `${key} .. " holds no order record Telefunc writes, or one at the last safe integer"`)
const countOk = (n: string) => `${n} == math.floor(${n}) and ${n} >= 0 and ${n} < ${TF_MAX_INTEGER}`
// A missing Broadcast record (new, evicted or flushed) starts at authority time `time`
// (Redis TIME's pair) in microseconds, above every seq it issued.
const firstSeqOf = (time: string) => `tonumber(${time}[1]) * 1000000 + tonumber(${time}[2])`
const NO_COMMIT_LUA = `string.rep('\\0', ${COMMIT_BYTES})`
const commitLua = (place: string) => `struct.pack('<dd', ${place}, now)`
// Declares tf_lane_order(raw): a Room lane's record decoded, zeros and no id for none, nil
// for one that `orderRefusal` refuses.
const ORDER_RECORD_LUA = `
local function tf_lane_order(raw)
  local no_id = string.rep('\\0', ${ID_BYTES})
  if not raw then return 0, no_id, ${NO_COMMIT_LUA}, 0, 0 end
  if #raw < ${LANE.bytes} then return nil end
  local place, id, reliable, kept_started, kept_bytes = struct.unpack('${LANE.format}', raw)
  if not (${countOk('place')}) or (place == 0) ~= (id == no_id) then return nil end
  return place, id, reliable, kept_started, kept_bytes
end
`

// A later server may have appended fields. Keep them when writing the fields we know.
const KEEP_ORDER_TAIL_LUA = 'if raw and #raw > #record then record = record .. string.sub(raw, #record + 1) end'

// What COMMIT and an operation's control commit write alike: a lane's order record, its
// frame's PUBLISH and the reply. The lane's local subscriptions awaiting the commit find
// their fence token ahead of its frame, after a byte no frame starts with.
const COMMIT_PRELUDE = `${REDIS_ORDERING_FRAME_LUA}${ORDER_RECORD_LUA}
local function tf_order_record(raw, place, id, reliable, kept_started, kept_bytes)
  local record = struct.pack('${LANE.format}', place, id, reliable, kept_started, kept_bytes)
  ${KEEP_ORDER_TAIL_LUA}
  return record
end
local function tf_publish(channel, token, frame)
  if token ~= '' then frame = string.char(${REDIS_DELIVERY_FENCE_BYTE}) .. token .. frame end
  return redis.call('PUBLISH', channel, frame)
end
-- '%.0f', as tostring keeps only 14 significant digits.
local function tf_accepted(seq, now)
  return string.format('{"kind":"accepted","seq":%.0f,"timestamp":%.0f}', seq, now)
end
local function tf_unheard(seq, now)
  return string.format('{"kind":"accepted","seq":%.0f,"timestamp":%.0f,"unheard":true}', seq, now)
end
`

// What a lane keeps of its reliable commits, for the servers that miss them: two lists, the
// recent and the older one, each its head and then one frame per commit, none left out. The
// head is the last reliable commit before them. Once the recent list is `keep_ms` old, or
// full, it takes the older one's place, so nothing is trimmed message by message, and a
// message is kept for `keep_ms` to twice that. A server that missed a commit that isn't kept
// has no use for what came before it, so both lists go with it, and with a recent list that
// Redis dropped. It leaves itself as the head: where there is no list, no reliable commit was
// made for `keep_ms`.
//
// A script's first write, after its checks: RPUSHX answers 0 where there is no list, and refuses
// a key of another type itself. It reads `keep_ms` ('' for a commit that isn't reliable),
// `list_bytes` (0 for one that isn't kept), `kept_key`, `kept_older_key`, `frame`, `now`, its
// `place`, and `reliable`, the last one before it; it takes `kept_started` and `kept_bytes`
// from the lane's order record and leaves them as the script writes them there.
const KEEP_LUA = `
if keep_ms ~= '' then
  local kept = 0
  if now < kept_started + keep_ms and kept_bytes + #frame <= list_bytes then
    ${heldCallLua('kept', 'list', "'RPUSHX', kept_key, frame", 'kept_key')}
  end
  if kept > 0 then
    kept_bytes = kept_bytes + #frame
  else
    ${holdsCheckLua('kept_key', 'list')}
    ${holdsCheckLua('kept_older_key', 'list')}
    ${allowedCall("'UNLINK', kept_key")}
    ${allowedCall("'RENAME', kept_key, kept_older_key")}
    ${allowedCall("'RPUSH', kept_key, ''")}
    ${allowedCall("'PEXPIREAT', kept_key, '0'")}
    if list_bytes > 0 and redis.call('EXISTS', kept_key) == 1 then
      redis.call('RENAME', kept_key, kept_older_key)
    else
      redis.call('UNLINK', kept_key, kept_older_key)
    end
    kept_started, kept_bytes = now, 0
    if list_bytes > 0 then
      redis.call('RPUSH', kept_key, reliable, frame)
      kept_bytes = #frame
    else
      redis.call('RPUSH', kept_key, ${commitLua('place')})
    end
    redis.call('PEXPIREAT', kept_key, string.format('%.0f', now + 2 * keep_ms))
  end
end
`

// What a lane keeps of its reliable commits after a place, the oldest first, and the last one
// before those it keeps; false where it keeps none.
//   KEYS: [1]=kept [2]=kept older ARGV: [1]=the place
const KEPT_AFTER_LUA = `
local after = tonumber(ARGV[1])
local function tf_place(frame)
  local high, low = struct.unpack('>I4I4', frame)
  return high * 4294967296 + low
end
local missed = {}
local function tf_take(key)
  local head = redis.call('LINDEX', key, 0)
  if not head then return false end
  -- Each has a place of its own, so those after it are among the last ones.
  local most = tf_place(redis.call('LINDEX', key, -1)) - after
  if most > 0 then
    local first = math.max(1, redis.call('LLEN', key) - most)
    for _, frame in ipairs(redis.call('LRANGE', key, first, -1)) do
      if tf_place(frame) > after then missed[#missed + 1] = frame end
    end
  end
  return head
end
local before = tf_take(KEYS[1])
if before and struct.unpack('<d', before) > after then
  local recent = missed
  missed = {}
  before = tf_take(KEYS[2]) or before
  for _, frame in ipairs(recent) do missed[#missed + 1] = frame end
end
return { before, missed }
`

// The ordering frames, without their payloads, of a lane's kept messages with the ids asked
// for, the oldest first.
//   KEYS: [1]=kept [2]=kept older ARGV: [1]=the bytes before a frame's ordering frame [2..]=the ids
const KEPT_ORDERINGS_LUA = `
local at, wanted, found = tonumber(ARGV[1]), {}, {}
for i = 2, #ARGV do wanted[ARGV[i]] = true end
for i = #KEYS, 1, -1 do
  for _, frame in ipairs(redis.call('LRANGE', KEYS[i], 1, -1)) do
    if wanted[string.sub(frame, at + ${ID_AT + 1}, at + ${PREV_AT})] then
      local size = string.byte(frame, at + ${SIZE_AT + 1}) or 0
      found[#found + 1] = string.sub(frame, at + 1, at + size)
    end
  end
end
return found
`

// Broadcast publish: next per-key seq, then one PUBLISH of this publish's place among the
// key's publishes of its kind (two u32 big-endian words, from 1) and the ordering frame,
// with its id and its kind's last publish's.
//   KEYS: [1]=order (ORDER_RECORD_LUA's Broadcast record) [2]=channel [3]=kept [4]=kept
//   older ARGV: [1]=payload [2]=kind ('text'|'binary') [3]=its id [4]=keep_ms
//   [5]=list_bytes, as KEEP_LUA reads them
// It runs on every publish, so it defines no function: its parts are built in.
const PUBLISH_LUA = `
local kept_key, kept_older_key, keep_ms, list_bytes = KEYS[3], KEYS[4], ARGV[4], tonumber(ARGV[5])
local t = redis.call('TIME')
local now = ${msOfTime('t')}
-- The key's record, or a missing one's start.
local no_id = string.rep('\\0', ${ID_BYTES})
local seq, text, binary, text_id, binary_id = ${firstSeqOf('t')}, 0, 0, no_id, no_id
local text_reliable, binary_reliable = ${NO_COMMIT_LUA}, ${NO_COMMIT_LUA}
local text_started, text_bytes, binary_started, binary_bytes = 0, 0, 0, 0
${heldCallLua('local raw', 'string', "'GET', KEYS[1]", 'KEYS[1]')}
if raw then
  if #raw < ${BROADCAST.bytes} then ${orderRefusal('KEYS[1]')} end
  seq, text, binary, text_id, binary_id, text_reliable, binary_reliable,
    text_started, text_bytes, binary_started, binary_bytes = struct.unpack('${BROADCAST.format}', raw)
  if not (${countOk('seq')} and ${countOk('text')} and ${countOk('binary')} and seq >= text + binary
    and (text == 0) == (text_id == no_id) and (binary == 0) == (binary_id == no_id)) then
    ${orderRefusal('KEYS[1]')}
  end
end
seq = seq + 1
local place, prev, reliable, kept_started, kept_bytes
if ARGV[2] == 'text' then
  text, prev, text_id = text + 1, text_id, ARGV[3]
  place, reliable, kept_started, kept_bytes = text, text_reliable, text_started, text_bytes
  if keep_ms ~= '' then text_reliable = ${commitLua('text')} end
else
  binary, prev, binary_id = binary + 1, binary_id, ARGV[3]
  place, reliable, kept_started, kept_bytes = binary, binary_reliable, binary_started, binary_bytes
  if keep_ms ~= '' then binary_reliable = ${commitLua('binary')} end
end
local frame = struct.pack('>I4I4I4I4I4I4', ${u64Words('place')}, ${u64Words('seq')}, ${u64Words('now')})
  .. ARGV[3] .. prev .. string.char(${HEADER_BYTES}) .. ARGV[1]
${allowedCall("'SET', KEYS[1], ''")}
${allowedCall("'PUBLISH', KEYS[2], ''")}
${KEEP_LUA}
if ARGV[2] == 'text' then
  text_started, text_bytes = kept_started, kept_bytes
else
  binary_started, binary_bytes = kept_started, kept_bytes
end
local record = struct.pack('${BROADCAST.format}', seq, text, binary, text_id, binary_id,
  text_reliable, binary_reliable, text_started, text_bytes, binary_started, binary_bytes)
${KEEP_ORDER_TAIL_LUA}
redis.call('SET', KEYS[1], record)
redis.call('PUBLISH', KEYS[2], frame)
return {seq, now}
`

// Writes a cell at `version`, lapsing at `lapses_at` (authority time) or never with none,
// or deletes it with no value; counts a counter cell, appending its key, value and
// changedAt to `reply`, if given (see CellCount).
//   KEYS: [4]=cell-index [5]=values [6]=versions, as every script that uses them
//   has them, and the lapses at `lapses`
// `tf_checked`: the counter cells the checks before the first write read, by key:
// `{ counter = <decoded> }`, or `{}` where the cell was absent. A count takes its cell
// from there, and only from there: a cell the script writes leaves it, so no script
// counts a cell it wrote, or counts one twice.
function cellWritesLua(lapses: string): string {
  return `
local tf_checked = {}
local function tf_write(key, value, version, lapses_at)
  tf_checked[key] = nil
  if value then
    redis.call('HSET', KEYS[5], key, value)
    redis.call('HSET', KEYS[6], key, version)
    redis.call('ZADD', KEYS[4], 0, key)
    redis.call('HSET', ${lapses}, key, lapses_at and string.format('%.0f', lapses_at) or '')
  else
    redis.call('HDEL', KEYS[5], key)
    redis.call('HDEL', KEYS[6], key)
    redis.call('ZREM', KEYS[4], key)
    redis.call('HDEL', ${lapses}, key)
  end
end
-- The calls tf_write and tf_count make.
local function tf_cell_writes_allowed()
  tf_allowed('HSET', KEYS[5], '', '')
  tf_allowed('HSET', KEYS[6], '', '')
  tf_allowed('ZADD', KEYS[4], '0', '')
  tf_allowed('HDEL', KEYS[5], '')
  tf_allowed('HDEL', KEYS[6], '')
  tf_allowed('ZREM', KEYS[4], '')
  tf_allowed('HSET', ${lapses}, '', '')
  tf_allowed('HDEL', ${lapses}, '')
end
local function tf_count(key, delta, create, version, now, reply)
  local checked = tf_checked[key]
  if not checked then error('a count of ' .. key .. ' had no check before the first write') end
  local counter = checked.counter
  local stored = counter ~= nil
  if not counter and create then counter = { value = 0 } end
  if not counter then return end
  if delta ~= 0 or not stored then
    counter.value = counter.value + delta
    counter.changedAt = now
    tf_write(key, string.format('{"value":%d,"changedAt":%d}', counter.value, counter.changedAt), version)
  end
  if not reply then return end
  reply[#reply + 1] = key
  reply[#reply + 1] = string.format('%d', counter.value)
  reply[#reply + 1] = string.format('%d', counter.changedAt)
end
`
}

// HEAD EXCHANGE: compares by form, then stores the next head, and counts a
// create's cells in its incarnation.
//   KEYS: [1]=head, and with counts or expected cells [2]=rev [3]=incarnation-keys [4]=cell-index
//   [5]=values [6]=versions [7]=lapses of
//         the next head's incarnation
//   ARGV: [1]=HeadExpectation JSON {form,rev?,lease?,cells?}
//   [2]=nextJson{rev,state,inc?,config,lease?,ttlMs?} [3..]=per counted
//         cell its key, delta and create ('1' or '')
const CELL_HOLDS = ['string', 'string', 'set', 'zset', 'hash', 'hash', 'hash'] as const
const HEAD_EXCHANGE_LUA = `${ALLOWED_LUA}${HEAD_PRELUDE}${cellWritesLua('KEYS[7]')}
local head_key = KEYS[1]
local now = tf_now()
${jsonLua('expected', 'ARGV[1]', "'the expected head'")}
${jsonLua('nx', 'ARGV[2]', "'the next head'")}
${headReadLua('head_key')}
local replaced = tf_head(raw_head, head_key)
local cur = tf_live(replaced, now)

local matches = false
if expected.form == 'absent' then
  matches = (cur == nil)
elseif cur ~= nil and cur.rev == expected.rev then
  if expected.form == 'takeover' then
    matches = (cur.state == 'closing' and cur.lease ~= nil and cur.lease['until'] < now)
  elseif expected.form == 'finalize' then
    matches = (cur.state == 'closing' and cur.lease ~= nil and cur.lease.id == expected.lease)
  else
    matches = true
    for _, cell in ipairs(expected.cells or {}) do
      ${heldCallLua('local version', CELL_HOLDS[5], "'HGET', KEYS[6], cell.key", 'KEYS[6]')}
      if (version or cjson.null) ~= cell.version then matches = false end
    end
  end
end
if not matches then
  if cur then return '{"tag":"conflict","current":' .. cjson.encode(cur) .. '}' end
  return '{"tag":"conflict","current":null}'
end

-- The rev the exchange's caller minted for this write, a random id: no later head under the id has it, whatever the
-- clock does.
local stored = { rev = nx.rev, state = nx.state, config = nx.config }
if nx.inc ~= nil then stored.inc = nx.inc end
if nx.lease ~= nil then stored.lease = { id = nx.lease.id, ['until'] = now + nx.lease.durationMs } end
if nx.ttlMs ~= nil then stored.exp = now + nx.ttlMs end
-- The incarnations the stored head and those before it replaced, lapsed or closed, newest first, so a start read of one
-- tells it ended from lost.
if replaced then
  local ended = {}
  if replaced.inc ~= nil and replaced.inc ~= stored.inc then ended[1] = replaced.inc end
  for _, inc in ipairs(replaced.ended or {}) do
    if #ended == ${HEAD_ENDED_MAX} then break end
    ended[#ended + 1] = inc
  end
  if #ended > 0 then stored.ended = ended end
end
local encoded = cjson.encode(stored)
if stored.exp ~= nil then tf_allowed('PEXPIREAT', head_key, '0') end
if #ARGV > 2 then
  tf_allowed('INCR', KEYS[2])
  tf_cell_writes_allowed()
  tf_allowed('SADD', KEYS[3], '')
  ${incrementableLua('KEYS[2]')}
  for at = 3, #ARGV, 3 do
    local delta = tonumber(ARGV[at + 1])
    ${countableLua('KEYS[5]', 'ARGV[at]', 'delta')}
  end
  -- The keys the writes below reach that no command above read (KEYS[2] and KEYS[5] were).
  ${holdsCheckLua('KEYS[3]', CELL_HOLDS[2])}
  ${holdsCheckLua('KEYS[4]', CELL_HOLDS[3])}
  ${holdsCheckLua('KEYS[6]', CELL_HOLDS[5])}
  ${holdsCheckLua('KEYS[7]', CELL_HOLDS[6])}
end
redis.call('SET', head_key, encoded)
if stored.exp ~= nil then
  redis.call('PEXPIREAT', head_key, stored.state == 'closed' and stored.exp or stored.exp + ${HEAD_KEPT_PAST_LAPSE_MS})
end
if #ARGV > 2 then
  local version = redis.call('INCR', KEYS[2])
  for at = 3, #ARGV, 3 do tf_count(ARGV[at], tonumber(ARGV[at + 1]), ARGV[at + 2] == '1', version, now) end
  redis.call('SADD', KEYS[3], KEYS[2], KEYS[4], KEYS[5], KEYS[6], KEYS[7])
end
return '{"tag":"head","head":' .. encoded .. '}'
`

// A head read and the clock used to interpret its logical tombstone are one slot-owner operation.
//   KEYS: [1]=head
const READ_HEAD_LUA = `${HEAD_PRELUDE}
local now = tf_now()
local head = tf_live_head(redis.call('GET', KEYS[1]), KEYS[1], now)
if not head then return '{"head":null}' end
return '{"head":' .. cjson.encode(head) .. '}'
`

// Reads the named cells, or every cell under a prefix, each with its version, while the
// head still names the incarnation (closing tails may read), after the authority time of
// the read. A missing cell is left out.
//   KEYS: [1]=head [2]=cell-index [3]=values [4]=versions [5]=lapses ARGV: [1]=inc
//   [2..5]=the read's beside ('1' then of, reference and target; '' and three '' for
//   none) [6]='keys' then the cell keys, or 'prefix' then the prefix
// No UTF-8 text holds the byte 0xFF, so a prefix's range ends past every key under it.
// Appends each of keys[first..] that has a value, with its value, its version and
// whether it lapsed by `now` ('1' or '0'), to reply. With beside, each such cell also
// gets what its reference names: 'none' where the cell has none (as does every cell
// outside of), else 'cell' and the named cell's value, or 'gone' where that cell is
// absent, so a reply's tag ends ':beside'.
const CELLS_REPLY_LUA = `
local function tf_cells_reply(reply, keys, first, now, beside, of, reference, target)
  beside = beside == '1'
  if beside then reply[1] = reply[1] .. ':beside' end
  for i = first, #keys do
    local value = redis.call('HGET', KEYS[3], keys[i])
    if value then
      reply[#reply + 1] = keys[i]
      reply[#reply + 1] = value
      reply[#reply + 1] = redis.call('HGET', KEYS[4], keys[i])
      local raw_lapse = redis.call('HGET', KEYS[5], keys[i])
      ${lapsedLua('lapsed', 'raw_lapse', 'now', "KEYS[5] .. ' of ' .. keys[i]")}
      reply[#reply + 1] = lapsed and '1' or '0'
      if beside then
        local named = false
        if string.sub(keys[i], 1, #of) == of then
          named = redis.call('HGET', KEYS[3], reference .. string.sub(keys[i], #of + 1))
        end
        if not named then
          reply[#reply + 1] = 'none'
          reply[#reply + 1] = ''
        else
          local cell = redis.call('HGET', KEYS[3], target .. named)
          reply[#reply + 1] = cell and 'cell' or 'gone'
          reply[#reply + 1] = cell or ''
        end
      end
    end
  end
  return reply
end
`

const READ_CELLS_LUA = `${HEAD_PRELUDE}${CELLS_REPLY_LUA}
local now = tf_now()
local head = tf_live_head(redis.call('GET', KEYS[1]), KEYS[1], now)
if not head or head.inc ~= ARGV[1] then return {'stale-incarnation'} end
local keys, first = ARGV, 7
if ARGV[6] == 'prefix' then
  keys, first = redis.call('ZRANGEBYLEX', KEYS[2], '[' .. ARGV[7], '(' .. ARGV[7] .. '\\255'), 1
end
return tf_cells_reply({'cells', string.format('%.0f', now)}, keys, first, now, ARGV[2], ARGV[3], ARGV[4], ARGV[5])
`

// A server's check-in (`CheckIn`): its cell written again, at a version of its own, as a
// plan that read it lapsed expects the version it read; then what the server asked.
//   KEYS: [1]=head [2]=cell-index [3]=values [4]=versions [5]=lapses [6]=control order
//   [7]=rev ARGV: [1]=inc [2..4]=the key of the cell to keep, its bytes and its lapse in
//   ms ('' three times for none) [5]=the prefix of the lapsed cells [6..]=the cell keys
//   Reply: {'checked-in', now, '1' where it kept the cell or '0', the head, the control
//   lane's place, {key, value, ...}, {lapsed key, ...}}
const CHECK_IN_LUA = `${ALLOWED_LUA}${HEAD_PRELUDE}${ORDER_RECORD_LUA}
local now = tf_now()
${headReadLua('KEYS[1]')}
local head = tf_live_head(raw_head, KEYS[1], now)
if not head or head.inc ~= ARGV[1] or head.state ~= 'open' then return {'stale-incarnation'} end
${heldCallLua('local raw_order', 'string', "'GET', KEYS[6]", 'KEYS[6]')}
local place = tf_lane_order(raw_order)
if not place then ${orderRefusal('KEYS[6]')} end
${holdsCheckLua('KEYS[2]', CELL_HOLDS[3])}
${holdsCheckLua('KEYS[3]', CELL_HOLDS[4])}
${holdsCheckLua('KEYS[4]', CELL_HOLDS[5])}
${holdsCheckLua('KEYS[5]', CELL_HOLDS[6])}
local kept = ARGV[2] ~= '' and redis.call('HGET', KEYS[3], ARGV[2])
local lapsed_keys = {}
for _, key in ipairs(redis.call('ZRANGEBYLEX', KEYS[2], '[' .. ARGV[5], '(' .. ARGV[5] .. '\\255')) do
  local raw_lapse = redis.call('HGET', KEYS[5], key)
  ${lapsedLua('lapsed', 'raw_lapse', 'now', "KEYS[5] .. ' of ' .. key")}
  if lapsed and not (kept and key == ARGV[2]) then lapsed_keys[#lapsed_keys + 1] = key end
end
local cells = {}
for i = 6, #ARGV do
  local value = redis.call('HGET', KEYS[3], ARGV[i])
  if value then
    cells[#cells + 1] = ARGV[i]
    cells[#cells + 1] = value
  end
end
if kept then
  ${incrementableLua('KEYS[7]')}
  tf_allowed('INCR', KEYS[7])
  tf_allowed('HSET', KEYS[4], '', '')
  if kept ~= ARGV[3] then redis.call('HSET', KEYS[3], ARGV[2], ARGV[3]) end
  redis.call('HSET', KEYS[4], ARGV[2], redis.call('INCR', KEYS[7]))
  redis.call('HSET', KEYS[5], ARGV[2], string.format('%.0f', now + tonumber(ARGV[4])))
end
return {'checked-in', string.format('%.0f', now), kept and '1' or '0', raw_head,
  string.format('%.0f', place), cells, lapsed_keys}
`

// The expiring cells of the keys that Redis hasn't expired yet, after the
// head names the incarnation.
//   KEYS: [1]=head, then per cell its expiring key ARGV: [1]=inc, then per cell its key
const READ_EXPIRING_CELLS_LUA = `${HEAD_PRELUDE}
local head = tf_live_head(redis.call('GET', KEYS[1]), KEYS[1], tf_now())
if not head or head.inc ~= ARGV[1] then return {'stale-incarnation'} end
local reply = {'cells'}
for i = 2, #KEYS do
  local bytes = redis.call('GET', KEYS[i])
  if bytes then
    reply[#reply + 1] = ARGV[i]
    reply[#reply + 1] = bytes
  end
end
return reply
`

// A prefix read's page: up to ARGV[4] cells of the index range from ARGV[2]
// ('[' then the prefix, or '(' then the previous page's last key) to past the
// prefix ARGV[3], after the authority time of the read. A full page is tagged
// 'more', with its last key after the time.
//   KEYS: [1]=head [2]=cell-index [3]=values [4]=versions [5]=lapses ARGV:
//   [1]=inc [2]=range start [3]=prefix [4]=page size [5..8]=the read's
//   beside, as for READ_CELLS_LUA
const READ_CELL_PAGE_LUA = `${HEAD_PRELUDE}${CELLS_REPLY_LUA}
local now = tf_now()
local head = tf_live_head(redis.call('GET', KEYS[1]), KEYS[1], now)
if not head or head.inc ~= ARGV[1] then return {'stale-incarnation'} end
local limit = tonumber(ARGV[4])
local keys = redis.call('ZRANGEBYLEX', KEYS[2], ARGV[2], '(' .. ARGV[3] .. '\\255', 'LIMIT', 0, limit)
local time = string.format('%.0f', now)
if #keys < limit then return tf_cells_reply({'cells', time}, keys, 1, now, ARGV[5], ARGV[6], ARGV[7], ARGV[8]) end
return tf_cells_reply({'more', time, keys[#keys]}, keys, 1, now, ARGV[5], ARGV[6], ARGV[7], ARGV[8])
`

// The history a start is read from, read before anything else: the node's replication
// id, and on a Cluster its config epoch, which a slot moving away and back raises. A
// node that isn't a primary answers TFSTALE, read again, unless the read asks a former
// master (`tf_former`); a user whose ACL denies INFO, or CLUSTER INFO on a Cluster,
// TFINFO, before anything is read or written.
const AUTHORITY_LUA = `
local function tf_authority()
  if redis.acl_check_cmd and not redis.acl_check_cmd('INFO', 'replication') then
    return nil, redis.error_reply("TFINFO INFO")
  end
  local info = redis.call('INFO', 'replication')
  if not tf_former and not string.find(info, 'role:master', 1, true) then
    return nil, redis.error_reply("TFSTALE a subscription's start reached a replica")
  end
  local authority = string.match(info, 'master_replid:(%x+)')
  -- Only a Cluster has a config epoch, which only CLUSTER INFO tells.
  if not string.find(redis.call('INFO', 'cluster'), 'cluster_enabled:1', 1, true) then return authority end
  if redis.acl_check_cmd and not redis.acl_check_cmd('CLUSTER', 'INFO') then
    return nil, redis.error_reply("TFINFO CLUSTER INFO")
  end
  local cluster = redis.pcall('CLUSTER', 'INFO')
  if type(cluster) == 'table' and cluster.err then return nil, cluster end
  return authority .. ':' .. string.match(cluster, 'cluster_my_epoch:(%d+)')
end
local authority, refusal = tf_authority()
if not authority then return refusal end
`

// A Room start read's authority and head check. `ended`: 1 where the stored head names the
// incarnation ARGV[1] closed or lapsed, or among those it replaced, whose lanes' last
// commits Redis keeps as long as their messages (`DROP_PAGE_LUA`). It replies nil where no
// head names it, as after Redis lost its data.
const ROOM_START_LUA = `${HEAD_PRELUDE}${AUTHORITY_LUA}
local stored = tf_head(redis.call('GET', KEYS[1]), KEYS[1])
if not stored then return false end
local ended = 0
if stored.inc ~= ARGV[1] then
  for _, inc in ipairs(stored.ended or {}) do
    if inc == ARGV[1] then ended = 1 end
  end
  if ended == 0 then return false end
elseif stored.state ~= 'open' or not tf_live(stored, tf_now()) then
  ended = 1
end
`

// Read once SUBSCRIBE is acknowledged: a lane subscription is live only while its
// incarnation is the open head, so one closed or dropped during establishment is never
// reported ready, and its frames start after its lane's last commit.
//   KEYS: [1]=head [2]=order: the order hash of an inbox or binary lane's member, or
//   another lane's own key ARGV: [1]=inc [2]=an inbox or binary lane's key, or ''
//   Reply: nil as ROOM_START_LUA's, else {authority, ended, the lane's order record or
//   '' before its first commit}
const LANE_START_LUA = `${ROOM_START_LUA}
local mark
if ARGV[2] == '' then mark = redis.call('GET', KEYS[2]) else mark = redis.call('HGET', KEYS[2], ARGV[2]) end
return {authority, ended, mark or ''}
`

// A page of a member's lanes' last commits, inbox included, read as LANE_START_LUA reads
// one lane's, for its every-track subscription.
//   KEYS: [1]=head [2]=the member's order hash ARGV: [1]=inc [2]=HSCAN
//   cursor Reply: nil as ROOM_START_LUA's, else {authority, ended, {next cursor,
//   {lane key, order record, ...}}}
const MEMBER_LANE_STARTS_LUA = `${ROOM_START_LUA}
return {authority, ended, redis.call('HSCAN', KEYS[2], ARGV[2], 'COUNT', ${LANE_PAGE_SIZE})}
`

// Read departed members' lanes last so the scan includes members who leave between pages.
//   KEYS: [1]=head [2]=the track's lane set [3]=the lanes of who left
//   ARGV: [1]=inc [2]=SSCAN cursor [3]=what a lane key of the track ends with
//   Reply: nil as ROOM_START_LUA's, else {authority, ended, {next cursor, {lane key, ...}},
//   {lane key, ...}}
const TRACK_LANES_LUA = `${ROOM_START_LUA}
local page = redis.call('SSCAN', KEYS[2], ARGV[2], 'COUNT', ${LANE_PAGE_SIZE})
local left = {}
if page[1] == '0' then
  for _, lane in ipairs(redis.call('ZRANGEBYSCORE', KEYS[3], string.format('%.0f', tf_now()), '+inf')) do
    if string.sub(lane, -#ARGV[3]) == ARGV[3] then left[#left + 1] = lane end
  end
end
return {authority, ended, page, left}
`

// Each binary lane's last commit, '' for one whose member's order is gone, read as LANE_START_LUA
// reads one lane's.
//   KEYS: [1]=head [2..]=each lane's member's order hash
//   ARGV: [1]=inc [2..]=the lane keys, in KEYS's order
//   Reply: nil as ROOM_START_LUA's, else {authority, ended, {mark, ...}}
const LANE_MARKS_LUA = `${ROOM_START_LUA}
local marks = {}
for i = 2, #KEYS do marks[i - 1] = redis.call('HGET', KEYS[i], ARGV[i]) or '' end
return {authority, ended, marks}
`

// Read once SUBSCRIBE is acknowledged: a key's frames start after its last publish.
// A key with none starts at authority time in microseconds, as PUBLISH_LUA would
// start it, so its first publish follows.
//   KEYS: [1]=order (ORDER_RECORD_LUA's Broadcast record) Reply: {authority, the record};
//   a former master's, '' where the key has none
const BROADCAST_START_LUA = `${AUTHORITY_LUA}
${heldCallLua('local raw', 'string', `'GET', KEYS[1]`, 'KEYS[1]')}
if raw or tf_former then return {authority, raw or ''} end
local t = redis.call('TIME')
local no_id = string.rep('\\0', ${ID_BYTES})
local none = ${NO_COMMIT_LUA}
raw = struct.pack('${BROADCAST.format}', ${firstSeqOf('t')}, 0, 0, no_id, no_id, none, none, 0, 0, 0, 0)
redis.call('SET', KEYS[1], raw)
return {authority, raw}
`

// A drop goes only while no live head names the incarnation: a caller that read
// another head may come after a turn that named it. Each answers 1 where it dropped, 0
// where the head names the incarnation.

// Drops a page of the incarnation's keys, which the manifest lists. Those that tell what each
// lane last carried stay as long as its messages, for a server that missed the end.
//   KEYS: [1]=head [2..n]=the keys to drop [n+1..]=the keys that stay for a while
//   ARGV: [1]=inc [2]=n [3]=how long they stay
// UNLINK takes a key of any type.
const DROP_PAGE_LUA = `${ALLOWED_LUA}${HEAD_PRELUDE}
${headReadLua('KEYS[1]')}
local now = tf_now()
local head = tf_live_head(raw_head, KEYS[1], now)
if head and head.inc == ARGV[1] then return 0 end
local last = tonumber(ARGV[2])
local deadline = string.format('%.0f', now + tonumber(ARGV[3]))
for i = last + 1, #KEYS do tf_allowed('PEXPIREAT', KEYS[i], deadline) end
if last >= 2 then redis.call('UNLINK', unpack(KEYS, 2, last)) end
for i = last + 1, #KEYS do redis.call('PEXPIREAT', KEYS[i], deadline) end
return 1
`

// Drops the manifest once its keys are; incarnation ids are never reused,
// so a repeated drop deletes nothing.
//   KEYS: [1]=invalidation-channel [2]=manifest [3]=head ARGV: [1]=inc
// UNLINK takes a key of any type: a manifest of another type is refused before it.
const DROP_INCARNATION_LUA = `${ALLOWED_LUA}${HEAD_PRELUDE}
${headReadLua('KEYS[3]')}
local head = tf_live_head(raw_head, KEYS[3], tf_now())
if head and head.inc == ARGV[1] then return 0 end
tf_allowed('PUBLISH', KEYS[1], '')
${holdsCheckLua('KEYS[2]', 'set')}
redis.call('UNLINK', KEYS[2])
redis.call('PUBLISH', KEYS[1], ARGV[1])
return 1
`

// CELLS EXCHANGE: all mutations and counts or none, while each expected cell is at its
// version; success implies the head precondition (open + inc) held at apply time. A
// commit's writes take the incarnation's next revision as version.
//   KEYS: [1]=head [2]=rev [3]=incarnation-keys [4]=cell-index [5]=values [6]=versions
//   [7]=lapses ARGV: [1]=inc [2..4]=how many mutated, expected and counted cells, then
//   per mutated cell its key, op('set'|'del'),
//         value and lapse in ms ('' for none), per expected cell its key and version (''
//         while absent), per counted cell its key, delta and create ('1' or '')
const CELLS_EXCHANGE_LUA = `${ALLOWED_LUA}${HEAD_PRELUDE}${cellWritesLua('KEYS[7]')}
local head_key, rev_key, incarnation_keys_key, cell_index_key, values_key, versions_key, lapses_key =
  KEYS[1], KEYS[2], KEYS[3], KEYS[4], KEYS[5], KEYS[6], KEYS[7]
local now = tf_now()
${headReadLua('head_key')}
local head = tf_live_head(raw_head, head_key, now)
if (not head) or head.inc ~= ARGV[1] or head.state ~= 'open' then return {'stale-incarnation'} end
local mutated, expected, counted = tonumber(ARGV[2]), tonumber(ARGV[3]), tonumber(ARGV[4])
${integerLua('mutated', "'the count of mutated cells'")}
${integerLua('expected', "'the count of expected cells'")}
${integerLua('counted', "'the count of counted cells'")}
local first_expected = 5 + 4 * mutated
local first_counted = first_expected + 2 * expected
for at = first_expected, first_counted - 1, 2 do
  ${heldCallLua('local version', CELL_HOLDS[5], "'HGET', versions_key, ARGV[at]", 'versions_key')}
  if (version or '') ~= ARGV[at + 1] then return {'conflict'} end
end
tf_cell_writes_allowed()
tf_allowed('SADD', incarnation_keys_key, '')
${incrementableLua('rev_key')}
for at = first_counted, first_counted + 3 * counted - 1, 3 do
  local delta = tonumber(ARGV[at + 1])
  ${countableLua('values_key', 'ARGV[at]', 'delta')}
end
-- The keys the writes below reach that no command above read.
${holdsCheckLua('incarnation_keys_key', CELL_HOLDS[2])}
${holdsCheckLua('cell_index_key', CELL_HOLDS[3])}
if expected == 0 then ${holdsCheckLua('versions_key', CELL_HOLDS[5])} end
if counted == 0 then ${holdsCheckLua('values_key', CELL_HOLDS[4])} end
${holdsCheckLua('lapses_key', CELL_HOLDS[6])}
local version = redis.call('INCR', rev_key)
for at = 5, first_expected - 1, 4 do
  local lapses_at = ARGV[at + 3] ~= '' and now + tonumber(ARGV[at + 3]) or nil
  tf_write(ARGV[at], ARGV[at + 1] == 'set' and ARGV[at + 2] or nil, version, lapses_at)
end
local reply = {'committed'}
for at = first_counted, first_counted + 3 * counted - 1, 3 do
  tf_count(ARGV[at], tonumber(ARGV[at + 1]), ARGV[at + 2] == '1', version, now, reply)
end
redis.call('SADD', incarnation_keys_key, rev_key, cell_index_key, values_key, versions_key, lapses_key)
return reply
`

// COMMIT: while the room is closing, only the close's control commit under its lease
// lands. A binary commit is also published on the every-track channel of its member and
// the every-member channel of its track, after its lane key's two-byte length and the
// key, so a receiver orders it by its own lane; no lane key is long enough for that
// length's first byte to read as the fence byte.

/** COMMIT's KEYS, by index: the script reads each by its name, and `commit.invoke`
 *  writes each there. A key the lane has none of repeats another: outside a binary
 *  lane, `everyTrackChannel` and `everyMemberChannel` repeat `channel` and
 *  `trackLanes` repeats `order`; for an unindexed retain, `memberRetained` and
 *  `trackRetained` repeat `retained`. */
const COMMIT_KEYS = {
  head: 0,
  /** The order hash of an inbox or binary lane's member, which holds the lane under its
   *  lane key; for any other lane, the lane's own key. */
  order: 1,
  retained: 2,
  channel: 3,
  incarnationKeys: 4,
  cellValues: 5,
  everyTrackChannel: 6,
  /** A retained binary lane's member's retained lanes. */
  memberRetained: 7,
  /** A retained binary lane's track's retained lanes. */
  trackRetained: 8,
  everyMemberChannel: 9,
  /** A binary lane's track's lane set, which its first commit enters. */
  trackLanes: 10,
  /** The incarnation's retained lanes. */
  retainedLanes: 11,
  /** The member each retained frame of a lane other than a binary one is from. */
  retainedOwners: 12,
  /** The lane's kept messages (`KEEP_LUA`). */
  kept: 13,
  keptOlder: 14,
} as const

/** COMMIT's ARGV, by index; the required cells' keys follow the last (`RequiredCells`). */
const COMMIT_ARGS = {
  inc: 0,
  laneKind: 1,
  /** `''` unless the close's control commit. */
  closingLease: 2,
  /** `'0'` or `'1'`. */
  retain: 3,
  payload: 4,
  /** The lane channel's local delivery-fence token, or `''`. */
  fenceToken: 5,
  laneKey: 6,
  /** The member a retained frame is from, `''` for none. */
  owner: 7,
  /** The commit's id. */
  id: 8,
  /** The required cells' beside: `'1'`, then its `of`, reference and
   *  target; `''` and three `''` for none. */
  requiredBeside: 9,
  requiredOf: 10,
  requiredReference: 11,
  requiredTarget: 12,
  /** As `KEEP_LUA` reads them. */
  keepMs: 13,
  listBytes: 14,
  requiredCells: 15,
} as const

/** Each name of `table` as the script reads it from the table `array` names: index 0 is
 *  `KEYS[1]` or `ARGV[1]`. Built once, at module load. */
function luaRefs<Name extends string>(array: string, table: Record<Name, number>): Record<Name, string> {
  const refs: Record<string, string> = {}
  for (const [name, index] of Object.entries<number>(table)) refs[name] = `${array}[${index + 1}]`
  assert(namesEach(refs, table))
  return refs
}

/** `refs` holds each name of `table`. */
function namesEach<Name extends string>(
  refs: Record<string, string>,
  table: Record<Name, number>,
): refs is Record<Name, string> {
  return Object.keys(table).every((name) => name in refs)
}

const COMMIT_KEY = luaRefs('KEYS', COMMIT_KEYS)
const COMMIT_ARG = luaRefs('ARGV', COMMIT_ARGS)

/** What each of COMMIT's KEYS that its checks name holds, by `COMMIT_KEYS`' names. */
const COMMIT_HOLD = {
  retained: 'string',
  incarnationKeys: 'set',
  cellValues: 'hash',
  memberRetained: 'set',
  trackRetained: 'set',
  trackLanes: 'set',
  retainedLanes: 'set',
  retainedOwners: 'hash',
} satisfies Partial<Record<keyof typeof COMMIT_KEYS, Hold>>

/** Lua that takes `raw_order`, what a lane's order record at `orderKey` answered, into the
 *  locals `base`, `prev`, `reliable`, `kept_started` and `kept_bytes`: its last commit's place
 *  and id, 0 and no id with none yet, its last reliable one, and its recent list
 *  (`KEEP_LUA`). A record a later commit couldn't go on from is refused (`orderRefusal`). */
function laneOrderLua(orderKey: string): string {
  return `base, prev, reliable, kept_started, kept_bytes = tf_lane_order(raw_order)
if not base then ${orderRefusal(orderKey)} end`
}

const COMMIT_LUA = `${ALLOWED_LUA}${HEAD_PRELUDE}${COMMIT_PRELUDE}
local head_key, order_key, incarnation_keys_key = ${COMMIT_KEY.head}, ${COMMIT_KEY.order}, ${COMMIT_KEY.incarnationKeys}
local cell_values_key = ${COMMIT_KEY.cellValues}
local retained_key, retained_lanes_key = ${COMMIT_KEY.retained}, ${COMMIT_KEY.retainedLanes}
local owners_key, track_lanes_key = ${COMMIT_KEY.retainedOwners}, ${COMMIT_KEY.trackLanes}
local member_retained_key, track_retained_key = ${COMMIT_KEY.memberRetained}, ${COMMIT_KEY.trackRetained}
local kind, lane_key, id = ${COMMIT_ARG.laneKind}, ${COMMIT_ARG.laneKey}, ${COMMIT_ARG.id}
local kept_key, kept_older_key = ${COMMIT_KEY.kept}, ${COMMIT_KEY.keptOlder}
local keep_ms, list_bytes = ${COMMIT_ARG.keepMs}, tonumber(${COMMIT_ARG.listBytes})
local now = tf_now()
${headReadLua('head_key')}
local head = tf_live_head(raw_head, head_key, now)
local ok = false
if head and head.inc == ${COMMIT_ARG.inc} then
  if ${COMMIT_ARG.closingLease} == '' then
    ok = (head.state == 'open')
  else
    ok = (kind == 'control' and head.state == 'closing' and head.lease ~= nil
          and head.lease.id == ${COMMIT_ARG.closingLease} and now <= head.lease['until'])
  end
end
if not ok then return '{"kind":"stale-incarnation"}' end
-- Each required cell is there, and one under the beside's of has a reference whose target is there.
local required_beside, required_of = ${COMMIT_ARG.requiredBeside} == '1', ${COMMIT_ARG.requiredOf}
for i = ${COMMIT_ARGS.requiredCells + 1}, #ARGV do
  local key = ARGV[i]
  ${heldCallLua('local present', COMMIT_HOLD.cellValues, "'HEXISTS', cell_values_key, key", 'cell_values_key')}
  local held = present == 1
  if held and required_beside and string.sub(key, 1, #required_of) == required_of then
    local reference = ${COMMIT_ARG.requiredReference} .. string.sub(key, #required_of + 1)
    local named = redis.call('HGET', cell_values_key, reference)
    held = named and redis.call('HEXISTS', cell_values_key, ${COMMIT_ARG.requiredTarget} .. named) == 1
  end
  if not held then
    return '{"kind":"stale-cell","index":' .. (i - ${COMMIT_ARGS.requiredCells + 1}) .. '}'
  end
end

local binary = kind == 'binary'
local member_lane = binary or kind == 'inbox'
local retain = ${COMMIT_ARG.retain} == '1'
local raw_order, base, prev, reliable, kept_started, kept_bytes
if member_lane then
  ${heldCallLua('raw_order', 'hash', "'HGET', order_key, lane_key", 'order_key')}
else
  ${heldCallLua('raw_order', 'string', "'GET', order_key", 'order_key')}
end
${laneOrderLua('order_key')}
local seq = base + 1
local place = seq
local first_binary = binary and not raw_order
local frame = tf_ordering_frame(seq, now, id, prev, ${COMMIT_ARG.payload})
-- The calls past the first write, then the keys they reach that no command above read.
if member_lane then
  tf_allowed('HSET', order_key, lane_key, '')
else
  tf_allowed('SET', order_key, '')
end
tf_allowed('SADD', incarnation_keys_key, '')
tf_allowed('PUBLISH', ${COMMIT_KEY.channel}, '')
if binary then
  tf_allowed('SADD', track_lanes_key, '')
  tf_allowed('PUBLISH', ${COMMIT_KEY.everyTrackChannel}, '')
  tf_allowed('PUBLISH', ${COMMIT_KEY.everyMemberChannel}, '')
end
if retain then
  tf_allowed('EXISTS', retained_key)
  tf_allowed('SET', retained_key, '')
  tf_allowed('SADD', retained_lanes_key, '')
  if binary then
    tf_allowed('SADD', member_retained_key, '')
    tf_allowed('SADD', track_retained_key, '')
  else
    tf_allowed('HSET', owners_key, '', '')
    tf_allowed('HDEL', owners_key, '')
  end
end
${holdsCheckLua('incarnation_keys_key', COMMIT_HOLD.incarnationKeys)}
if first_binary then ${holdsCheckLua('track_lanes_key', COMMIT_HOLD.trackLanes)} end
if retain then
  ${holdsCheckLua('retained_key', COMMIT_HOLD.retained)}
  ${holdsCheckLua('retained_lanes_key', COMMIT_HOLD.retainedLanes)}
  if binary then
    ${holdsCheckLua('member_retained_key', COMMIT_HOLD.memberRetained)}
    ${holdsCheckLua('track_retained_key', COMMIT_HOLD.trackRetained)}
  else
    ${holdsCheckLua('owners_key', COMMIT_HOLD.retainedOwners)}
  end
end
${KEEP_LUA}
if keep_ms ~= '' then reliable = ${commitLua('seq')} end
local record = tf_order_record(raw_order, seq, id, reliable, kept_started, kept_bytes)
if member_lane then
  redis.call('HSET', order_key, lane_key, record)
else
  redis.call('SET', order_key, record)
end
redis.call('SADD', incarnation_keys_key, order_key)
if first_binary then
  redis.call('SADD', track_lanes_key, lane_key)
  redis.call('SADD', incarnation_keys_key, track_lanes_key)
end
if retain then
  -- A lane holding a retained frame is already indexed: its frame and index entries leave together.
  if redis.call('EXISTS', retained_key) == 0 then
    redis.call('SADD', incarnation_keys_key, retained_key, retained_lanes_key)
    redis.call('SADD', retained_lanes_key, lane_key)
    if binary then
      redis.call('SADD', member_retained_key, lane_key)
      redis.call('SADD', track_retained_key, lane_key)
      redis.call('SADD', incarnation_keys_key, member_retained_key, track_retained_key)
    end
  end
  redis.call('SET', retained_key, frame)
  if not binary then
    if ${COMMIT_ARG.owner} == '' then
      redis.call('HDEL', owners_key, lane_key)
    else
      redis.call('HSET', owners_key, lane_key, ${COMMIT_ARG.owner})
      redis.call('SADD', incarnation_keys_key, owners_key)
    end
  end
end
local heard = tf_publish(${COMMIT_KEY.channel}, ${COMMIT_ARG.fenceToken}, frame)
if kind == 'inbox' and heard == 0 then return tf_unheard(seq, now) end
if binary then
  local fan_in = struct.pack('>I2', #lane_key) .. lane_key .. frame
  redis.call('PUBLISH', ${COMMIT_KEY.everyTrackChannel}, fan_in)
  redis.call('PUBLISH', ${COMMIT_KEY.everyMemberChannel}, fan_in)
end
return tf_accepted(seq, now)
`

// Deletes one lane's retained frame. `member` and `track` are the retained
// lanes of a binary lane's member and its track; another lane repeats
// `retained` for both, and its owner leaves `owners`.
const RETAINED_DELETE_FN_LUA = `
local function tf_retained_delete(incarnation_keys, all, owners, retained, member, track, kind, lane_key)
  redis.call('SREM', incarnation_keys, retained)
  redis.call('SREM', all, lane_key)
  if kind == 'binary' then
    redis.call('SREM', member, lane_key)
    if redis.call('SCARD', member) == 0 then redis.call('SREM', incarnation_keys, member) end
    redis.call('SREM', track, lane_key)
    if redis.call('SCARD', track) == 0 then redis.call('SREM', incarnation_keys, track) end
  else
    redis.call('HDEL', owners, lane_key)
  end
  return redis.call('DEL', retained)
end
`

// OPERATION: an operation's writes, while the head names its incarnation open, every cell
// its plan read is still at the version it read, and each member it drops has the lanes
// and retained binary frames the executor read: the prefix drops, the mutations and
// counts at the incarnation's next revision, the members' retained binary frames and the
// semantic frame of each that owns it as the script finds it, the track lane sets of the
// members' binary lanes, then its control commit. A member's lane orders go once Redis has
// dropped the messages on them, for a server that is away meanwhile.
//   KEYS: `OPERATION_KEYS`, then the keys the plan gives the index of ARGV:
//   [1]=inc [2]=the plan, an `OperationPacket` as JSON (its type says what
//   each field holds and where its KEYS
//         and ARGV are), then the bytes the plan gives the index of
const OPERATION_KEYS = {
  head: 0,
  rev: 1,
  incarnationKeys: 2,
  // Where `cellWritesLua()` reads them.
  cellIndex: 3,
  cellValues: 4,
  cellVersions: 5,
  retainedLanes: 6,
  /** The semantic lane's retained frame. */
  semanticRetained: 7,
  retainedOwners: 8,
  cellLapses: 9,
  /** The binary lanes of who left, by when Redis has dropped their messages. */
  leftLanes: 10,
} as const
const OPERATION_KEY = luaRefs('KEYS', OPERATION_KEYS)
const OPERATION_HOLD = {
  incarnationKeys: 'set',
  cellIndex: 'zset',
  cellValues: 'hash',
  cellVersions: 'hash',
  retainedLanes: 'set',
  semanticRetained: 'string',
  retainedOwners: 'hash',
  cellLapses: 'hash',
  leftLanes: 'zset',
} satisfies Partial<Record<keyof typeof OPERATION_KEYS, Hold>>
/** What each key the plan gives the index of holds, by the plan's field
 *  and the key's place in its entry. */
const OPERATION_PLAN_HOLDS = {
  members: ['hash', 'set'],
  retained: ['string', 'set', 'set'],
  trackLanes: ['set'],
  expiring: ['string'],
} as const satisfies Record<string, readonly Hold[]>
/** The checks of the plan's entries' keys, each entry's first at the
 *  entry's field `at` (a Lua index). */
function planHoldsLua(field: 'retained' | 'trackLanes' | 'expiring', at: number): string {
  const checks = OPERATION_PLAN_HOLDS[field].map((holds, place) =>
    holdsCheckLua(`KEYS[entry[${at}] + ${place}]`, holds),
  )
  return `for _, entry in ipairs(plan.${field}) do\n  ${checks.join('\n  ')}\nend`
}

const OPERATION_LUA = `${ALLOWED_LUA}${HEAD_PRELUDE}${COMMIT_PRELUDE}
${cellWritesLua(OPERATION_KEY.cellLapses)}${RETAINED_DELETE_FN_LUA}
${jsonLua('plan', 'ARGV[2]', "'the operation'")}
local rev_key, incarnation_keys_key = ${OPERATION_KEY.rev}, ${OPERATION_KEY.incarnationKeys}
local cell_index_key, retained_lanes_key = ${OPERATION_KEY.cellIndex}, ${OPERATION_KEY.retainedLanes}
local semantic_key, owners_key = ${OPERATION_KEY.semanticRetained}, ${OPERATION_KEY.retainedOwners}
local left_lanes_key = ${OPERATION_KEY.leftLanes}
local now = tf_now()
${headReadLua(OPERATION_KEY.head)}
local head = tf_live_head(raw_head, ${OPERATION_KEY.head}, now)
if (not head) or head.inc ~= ARGV[1] or head.state ~= 'open' then return '{"kind":"stale-incarnation"}' end
for _, read in ipairs(plan.expect) do
  ${heldCallLua('local version', OPERATION_HOLD.cellVersions, `'HGET', ${OPERATION_KEY.cellVersions}, read[1]`, OPERATION_KEY.cellVersions)}
  if (version or '') ~= read[2] then return '{"kind":"conflict"}' end
end
for _, member in ipairs(plan.members) do
  ${heldCallLua('local lanes', OPERATION_PLAN_HOLDS.members[0], "'HLEN', KEYS[member[4]]", 'KEYS[member[4]]')}
  if lanes ~= member[2] then return '{"kind":"conflict"}' end
  ${heldCallLua('local retained', OPERATION_PLAN_HOLDS.members[1], "'SCARD', KEYS[member[4] + 1]", 'KEYS[member[4] + 1]')}
  if retained ~= member[3] then return '{"kind":"conflict"}' end
end
tf_cell_writes_allowed()
tf_allowed('INCR', rev_key)
tf_allowed('SADD', incarnation_keys_key, '')
tf_allowed('SREM', incarnation_keys_key, '')
for _, member in ipairs(plan.members) do tf_allowed('PEXPIREAT', KEYS[member[4]], '0') end
if #plan.members > 0 or #plan.retained > 0 then
  tf_allowed('HGET', owners_key, '')
  tf_allowed('HDEL', owners_key, '')
  tf_allowed('SREM', retained_lanes_key, '')
  tf_allowed('DEL', semantic_key)
end
for _, lane in ipairs(plan.retained) do
  tf_allowed('DEL', KEYS[lane[2]])
  for at = lane[2] + 1, lane[2] + 2 do
    tf_allowed('SREM', KEYS[at], '')
    tf_allowed('SCARD', KEYS[at])
  end
end
for _, lane in ipairs(plan.trackLanes) do
  tf_allowed('SREM', KEYS[lane[2]], '')
  tf_allowed('SCARD', KEYS[lane[2]])
end
if #plan.trackLanes > 0 then
  tf_allowed('ZADD', left_lanes_key, '0', '')
  tf_allowed('ZREMRANGEBYSCORE', left_lanes_key, '0', '0')
end
for _, cell in ipairs(plan.expiring) do tf_allowed('SET', KEYS[cell[3]], '', 'PX', '1') end
local commit_keys, commit_argv = plan.commit[1], plan.commit[2]
local order_key, raw_order, base, prev, reliable, kept_started, kept_bytes
if commit_keys then
  order_key = KEYS[commit_keys]
  tf_allowed('SET', order_key, '')
  tf_allowed('PUBLISH', KEYS[commit_keys + 1], '')
end
-- What a later write could fail on, checked before the first.
for _, cell in ipairs(plan.expiring) do
  local ttl = cell[2]
  ${integerLua('ttl', "'the TTL of ' .. KEYS[cell[3]]")}
  if ttl <= 0 then ${refuseLua('ERR', "'the TTL of ' .. KEYS[cell[3]] .. ' is not positive'")} end
end
local takes_revision = #plan.mutations > 0 or #plan.counts > 0
if takes_revision then ${incrementableLua('rev_key')} end
for _, count in ipairs(plan.counts) do
  local delta = count[2]
  ${countableLua(OPERATION_KEY.cellValues, 'count[1]', 'delta')}
end
if commit_keys then
  ${heldCallLua('raw_order', 'string', "'GET', order_key", 'order_key')}
  ${laneOrderLua('order_key')}
end
-- The keys the writes below reach that no command above read: the cell keys a write reaches unread, the members'
-- dropped frames and lane sets, and the expiring cells.
${holdsCheckLua('incarnation_keys_key', OPERATION_HOLD.incarnationKeys)}
if takes_revision or #plan.prefixes > 0 then
  if #plan.counts == 0 then ${holdsCheckLua(OPERATION_KEY.cellValues, OPERATION_HOLD.cellValues)} end
  if #plan.expect == 0 then ${holdsCheckLua(OPERATION_KEY.cellVersions, OPERATION_HOLD.cellVersions)} end
  if #plan.prefixes == 0 then ${holdsCheckLua('cell_index_key', OPERATION_HOLD.cellIndex)} end
  ${holdsCheckLua(OPERATION_KEY.cellLapses, OPERATION_HOLD.cellLapses)}
end
if #plan.members > 0 or #plan.retained > 0 then
  ${holdsCheckLua('retained_lanes_key', OPERATION_HOLD.retainedLanes)}
  ${holdsCheckLua('semantic_key', OPERATION_HOLD.semanticRetained)}
  ${holdsCheckLua('owners_key', OPERATION_HOLD.retainedOwners)}
end
${planHoldsLua('retained', 2)}
${planHoldsLua('trackLanes', 2)}
${planHoldsLua('expiring', 3)}
if #plan.trackLanes > 0 then
  -- The first write checks the lanes of who left, and drops those Redis keeps nothing of.
  ${heldCallLua('local ended', OPERATION_HOLD.leftLanes, "'ZREMRANGEBYSCORE', left_lanes_key, '-inf', string.format('%.0f', now)", 'left_lanes_key')}
end
for _, prefix in ipairs(plan.prefixes) do
  ${heldCallLua('local keys', OPERATION_HOLD.cellIndex, "'ZRANGEBYLEX', cell_index_key, '[' .. prefix, '(' .. prefix .. '\\255'", 'cell_index_key')}
  for _, key in ipairs(keys) do tf_write(key, nil, nil) end
end
local counters = {}
-- An operation that writes no cell, such as one that only checks what it read, takes no revision.
if takes_revision then
  local version = redis.call('INCR', rev_key)
  for _, mutation in ipairs(plan.mutations) do
    local lapses_at = mutation[3] and now + mutation[3] or nil
    tf_write(mutation[1], mutation[2] > 0 and ARGV[mutation[2]] or nil, version, lapses_at)
  end
  for _, count in ipairs(plan.counts) do tf_count(count[1], count[2], count[3], version, now, counters) end
end
if takes_revision or #plan.prefixes > 0 then
  local written = { rev_key, cell_index_key, ${OPERATION_KEY.cellValues}, ${OPERATION_KEY.cellVersions},
    ${OPERATION_KEY.cellLapses} }
  if #plan.trackLanes > 0 then written[#written + 1] = left_lanes_key end
  redis.call('SADD', incarnation_keys_key, unpack(written))
end
local kept_until = string.format('%.0f', now + plan.keptMs)
for _, member in ipairs(plan.members) do
  redis.call('SREM', incarnation_keys_key, KEYS[member[4]])
  redis.call('PEXPIREAT', KEYS[member[4]], kept_until)
  if redis.call('HGET', owners_key, plan.semantic) == member[1] then
    tf_retained_delete(incarnation_keys_key, retained_lanes_key, owners_key, semantic_key, semantic_key, semantic_key,
      'semantic', plan.semantic)
  end
end
for _, lane in ipairs(plan.retained) do
  local at = lane[2]
  tf_retained_delete(incarnation_keys_key, retained_lanes_key, owners_key, KEYS[at], KEYS[at + 1], KEYS[at + 2],
    'binary', lane[1])
end
local left = {}
for _, lane in ipairs(plan.trackLanes) do
  redis.call('SREM', KEYS[lane[2]], lane[1])
  if redis.call('SCARD', KEYS[lane[2]]) == 0 then redis.call('SREM', incarnation_keys_key, KEYS[lane[2]]) end
  left[#left + 1] = kept_until
  left[#left + 1] = lane[1]
end
-- In parts, as Lua unpacks a few thousand values at most and a member may have as many tracks.
for at = 1, #left, 1000 do redis.call('ZADD', left_lanes_key, unpack(left, at, math.min(at + 999, #left))) end
for _, cell in ipairs(plan.expiring) do redis.call('SET', KEYS[cell[3]], ARGV[cell[1]], 'PX', cell[2]) end
local commit = 'null'
if commit_keys then
  local payload, token, id = ARGV[commit_argv], ARGV[commit_argv + 1], ARGV[commit_argv + 2]
  local seq = base + 1
  redis.call('SET', order_key, tf_order_record(raw_order, seq, id, reliable, kept_started, kept_bytes))
  redis.call('SADD', incarnation_keys_key, order_key)
  tf_publish(KEYS[commit_keys + 1], token, tf_ordering_frame(seq, now, id, prev, payload))
  commit = tf_accepted(seq, now)
end
return {commit, unpack(counters)}
`

// Directory records use three co-slotted global keys. Put and compare-delete are each one
// atomic record, so a delete given the listing it read erases nothing a put wrote since:
// each put writes a listing no put wrote before.
//   KEYS: [1]=index [2]=tags [3]=checks ARGV: [1]=room id [2]=the listing, its tag and
//   version (`directoryPut()` in RedisRoomDriver.ts) [3]=when it is
//         due, '' for never [4]=the least delay from authority time (put only)
const DIRECTORY_HOLDS = ['zset', 'hash', 'zset'] as const
const DIRECTORY_PUT_LUA = `${ALLOWED_LUA}${NOW_LUA}
tf_allowed('HSET', KEYS[2], '', '')
-- The check's time is read before the first write, as TIME is a call the user's ACL can refuse too.
local at
if ARGV[3] == '' then
  tf_allowed('ZREM', KEYS[3], '')
else
  tf_allowed('ZADD', KEYS[3], '0', '')
  local due, delay = tonumber(ARGV[3]), tonumber(ARGV[4])
  ${numberLua('due', "'the due time'")}
  ${numberLua('delay', "'the least delay'")}
  at = math.max(due, tf_now() + delay)
end
-- The first write, a ZADD, checks the index; the keys the writes after it reach are checked before it.
${holdsCheckLua('KEYS[2]', DIRECTORY_HOLDS[1])}
${holdsCheckLua('KEYS[3]', DIRECTORY_HOLDS[2])}
${heldCallLua('local indexed', DIRECTORY_HOLDS[0], "'ZADD', KEYS[1], 0, ARGV[1]", 'KEYS[1]')}
redis.call('HSET', KEYS[2], ARGV[1], ARGV[2])
if at == nil then
  redis.call('ZREM', KEYS[3], ARGV[1])
else
  redis.call('ZADD', KEYS[3], string.format('%.0f', at), ARGV[1])
end
return 1
`

const DIRECTORY_DELETE_LUA = `${ALLOWED_LUA}
${heldCallLua('local tag', DIRECTORY_HOLDS[1], "'HGET', KEYS[2], ARGV[1]", 'KEYS[2]')}
if tag ~= ARGV[2] then return 0 end
tf_allowed('ZREM', KEYS[1], '')
tf_allowed('ZREM', KEYS[3], '')
${holdsCheckLua('KEYS[1]', DIRECTORY_HOLDS[0])}
${holdsCheckLua('KEYS[3]', DIRECTORY_HOLDS[2])}
redis.call('HDEL', KEYS[2], ARGV[1])
redis.call('ZREM', KEYS[1], ARGV[1])
redis.call('ZREM', KEYS[3], ARGV[1])
return 1
`

// Shows the sign of the server ARGV[1], unless it is '', for ARGV[2] ms. Returns those of the servers
// ARGV[3..] whose sign is there.
//   KEYS: [1]=own sign [2..]=the asked servers' signs
const SERVER_SIGNS_LUA = `${ALLOWED_LUA}
tf_allowed('GET', KEYS[1])
${heldCallLua('local shown', 'string', "'GET', KEYS[1]", 'KEYS[1]')}
if ARGV[1] ~= '' then redis.call('SET', KEYS[1], '', 'PX', ARGV[2]) end
local there = {}
for i = 2, #KEYS do
  if redis.call('EXISTS', KEYS[i]) == 1 then table.insert(there, ARGV[i + 1]) end
end
return there
`

// Up to ARGV[1] entries due at authority time, earliest first: each room id, then its listing.
//   KEYS: [1]=checks [2]=tags
const DIRECTORY_DUE_LUA = `${NOW_LUA}
local reply = {}
local now = string.format('%.0f', tf_now())
for _, roomId in ipairs(redis.call('ZRANGEBYSCORE', KEYS[1], '-inf', now, 'LIMIT', 0, tonumber(ARGV[1]))) do
  reply[#reply + 1] = roomId
  reply[#reply + 1] = redis.call('HGET', KEYS[2], roomId)
end
return reply
`

type Invocation = {
  keys: readonly string[]
  argv: ReadonlyArray<string | Buffer>
  /** The message the call commits, whose id is among its ARGV. */
  message?: OutgoingMessage | undefined
}

type RedisWrite = false | 'call' | 'message'

/** One script: whether it writes, its KEYS and ARGV for a call, and its reply
 *  decoded. `numberOfKeys` is how many KEYS every call gives, `null` where a call's
 *  own input decides; `binaryReply` reads bulk strings as Buffers; a start read's
 *  `formerScript` is the same read as a Cluster node that lost the key's slot answers
 *  it, from its own data (`startRead`). */
type RedisCommand<Input, Output> = {
  readonly script: StoreScript
  /** The same script for several messages in one call (`packedLua()`). */
  readonly packed?: StoreScript
  /** It may write: a failure that Redis doesn't prove came before it ran may have taken effect. */
  readonly writes: RedisWrite
  readonly numberOfKeys: number | null
  readonly binaryReply?: true
  readonly formerScript?: StoreScript
  invoke(prefix: string, input: Input): Invocation
  parse(reply: unknown, input: Input): Output
}

const command = <Input, Output>(spec: RedisCommand<Input, Output>): RedisCommand<Input, Output> => spec

/** `lua` run once per message of a package, which Redis runs or refuses as a whole: a message's
 *  own refusal is its answer.
 *    KEYS: each message's, in turn  ARGV: [1]=how many KEYS a message has, then each message's
 *    count of ARGV and its ARGV */
const packedLua = (lua: string) => `
local function tf_one(KEYS, ARGV)
${lua}
end
local per, at, answers = tonumber(ARGV[1]), 2, {}
for first = 1, #KEYS, per do
  local last = at + tonumber(ARGV[at])
  local ran, answer = pcall(tf_one, { unpack(KEYS, first, first + per - 1) }, { unpack(ARGV, at + 1, last) })
  if not ran and type(answer) == 'string' then answer = { err = answer } end
  answers[#answers + 1] = answer
  at = last + 1
end
return answers
`

/** A start read's script, and the same read as a Cluster node that lost the key's slot
 *  answers it: from a replica too, and writing nothing. */
const startRead = (lua: string) => ({
  script: scriptOf(`local tf_former = false\n${lua}`),
  formerScript: scriptOf(`local tf_former = true\n${lua}`),
})

type RoomInc = { roomId: string; inc: string }
type DirectoryPutInput = { roomId: string; listing: string; checkAt: number; minDelayMs: number }

/** An operation's commit on `kit.OPERATION_COMMIT_LANE`, by that lane's route. */
type ControlCommit = {
  laneKey: string
  channels: CommitChannels
  /** Its own bytes, as a request can go past the call. */
  payload: Buffer
  message: OutgoingMessage
  /** The token of its lane channel's delivery fence, `''` for none. */
  fenceToken: string
}

type CommitInput = RoomInc &
  ControlCommit & {
    lane: LaneId
    retain: boolean
    /** Null for a commit no server that missed it reads later. */
    keep: Keep | null
    owner: string | undefined
    closingLease: string | undefined
    required: RequiredCells | undefined
    kit: RoomPlaneKit
  }

/** `payload` and `message` as a commit's. */
type PublishInput = { route: BroadcastRoute; payload: string | Buffer; message: OutgoingMessage; keep: Keep | null }

/** The commit script's JSON reply: a required cell that doesn't hold by its index among them. */
type CommitReply =
  | StaleIncarnation
  | { kind: 'stale-cell'; index: number }
  /** `unheard`: a private message with no subscriber on the node that published it. */
  | { kind: 'accepted'; seq: number; timestamp: number; unheard?: true }

type AcceptedReply = Extract<CommitReply, { kind: 'accepted' }>
/** A commit as the driver hands it on: a required cell that doesn't hold by its key. */
type CommitOutcome = StaleCommit | AcceptedReply

/** OPERATION_LUA's ARGV[2], as JSON: what the plan read and wrote. A `keys` number
 *  is where the entry's KEYS start, and `invoke` alone decides the order of the
 *  KEYS past the script's fixed ones. */
type OperationPacket = {
  /** Each cell the plan read, with its version as read ('' while absent): the
   *  script applies nothing once one moved. */
  expect: [key: string, version: string][]
  /** Each member the plan drops, with its lane orders and retained lanes counted as read;
   *  its order hash and retained lanes are its KEYS. */
  members: [member: string, lanes: number, retained: number, keys: number][]
  /** For how long Redis may still keep a dropped member's messages. */
  keptMs: number
  /** The semantic lane's key, whose retained frame goes with a dropped member that owns it. */
  semantic: string
  /** The cell prefixes the plan drops, before its mutations. */
  prefixes: string[]
  /** Each cell write: its key, its bytes' index in ARGV, 0 for a delete, and its
   *  lapse in ms for a cell that lapses. */
  mutations: ([key: string, argv: number] | [key: string, argv: number, lapsesInMs: number])[]
  /** Each counter cell's change (`CellCount`). */
  counts: [key: string, delta: number, create: boolean][]
  /** The dropped members' retained binary lanes; a frame's key and its member's and
   *  track's retained lanes are its KEYS. */
  retained: [lane: string, keys: number][]
  /** The dropped members' binary lanes, which leave their tracks' lane sets, their KEY, for those of who left. */
  trackLanes: [lane: string, keys: number][]
  /** Each expiring cell: its bytes' index in ARGV, its TTL, and its KEY. */
  expiring: [argv: number, ttlMs: number, keys: number][]
  /** The control commit's KEYS, its lane's order and channel, and its ARGV: the payload,
   *  the fence token and the commit's id; empty without a commit. */
  commit: [keys: number, argv: number] | []
}

/** What OPERATION applies: an operation's writes, the version each cell its plan read was
 *  at ('' while absent), each member it drops with the lanes its order hash had and the
 *  binary lanes it retained, and its commit. */
type OperationInput = RoomInc & {
  writes: OperationWrites
  reads: ReadonlyMap<string, string>
  members: readonly { member: string; lanes: readonly string[]; retained: readonly string[] }[]
  commit: ControlCommit | null
  kit: RoomPlaneKit
}

type OperationOutcome =
  | StaleIncarnation
  | { kind: 'conflict' }
  | { kind: 'done'; counters: Map<string, CellCounter>; commit: AcceptedReply | null }

const REDIS_COMMANDS = {
  publish: command({
    writes: 'message',
    script: scriptOf(PUBLISH_LUA),
    packed: scriptOf(packedLua(PUBLISH_LUA)),
    numberOfKeys: 4,
    invoke: (prefix, { route, payload, message, keep }: PublishInput) => {
      const data = publishedData(payload)
      if (typeof data === 'string') assertPublishable(Buffer.byteLength(data))
      else assertPublishable(data.byteLength)
      return {
        keys: broadcastPublishKeys(prefix, route),
        // ioredis sends a string as UTF-8.
        argv: [payload, route.kind, message.id, ...keepArgv(keep)],
        message,
      }
    },
    parse: (reply) => {
      // The ordering itself is checked by core, as every driver's is.
      const [seq, timestamp] = twoOf(list(reply))
      return { seq: number(seq), timestamp: number(timestamp) }
    },
  }),
  headExchange: command({
    writes: 'call',
    script: scriptOf(HEAD_EXCHANGE_LUA),
    numberOfKeys: null,
    invoke: (
      prefix,
      {
        roomId,
        expected,
        next,
      }: {
        roomId: string
        expected: HeadExpectation
        next: HeadNext
      },
    ) => {
      const { counts = [] } = next
      const inc = next.head.currentInc
      let keys = [headKey(prefix, roomId)]
      const namesCells = counts.length > 0 || (expected.form === 'rev' && expected.cells !== undefined)
      if (namesCells && inc !== null) keys = cellWriteKeys(prefix, { roomId, inc })
      return { keys, argv: [JSON.stringify(expected), encodeNext(next), ...countsArgv(counts)] }
    },
    parse: (reply): HeadExchangeResult => {
      const parsed = json(reply)
      assert(isObject(parsed), 'Head exchange script returned an unexpected reply')
      if (parsed.tag === 'head') return { kind: 'committed', head: publicHead(parsed.head) }
      assert(parsed.tag === 'conflict', 'Head exchange script returned an unexpected reply')
      if (parsed.current === null) return { kind: 'conflict', current: null }
      return { kind: 'conflict', current: publicHead(parsed.current) }
    },
  }),
  readHead: command({
    writes: false,
    script: scriptOf(READ_HEAD_LUA),
    numberOfKeys: 1,
    invoke: (prefix, roomId: string) => ({ keys: [headKey(prefix, roomId)], argv: [] }),
    parse: (reply): RoomHead | null => {
      const parsed = json(reply)
      assert(isObject(parsed), 'Head read script returned an unexpected reply')
      if (parsed.head === null) return null
      return publicHead(parsed.head)
    },
  }),
  readCells: command({
    writes: false,
    script: scriptOf(READ_CELLS_LUA),
    numberOfKeys: 5,
    binaryReply: true,
    invoke: (prefix, { roomId, inc, sel }: RoomInc & { sel: CellSelection }) => {
      let selected: string[]
      if (sel.kind === 'keys') selected = ['keys', ...sel.keys]
      else selected = ['prefix', sel.prefix]
      return {
        keys: cellReadKeys(prefix, { roomId, inc }),
        argv: [inc, ...besideArgv(sel.beside), ...selected],
      }
    },
    parse: (reply): CellsRead => cellsRead(reply),
  }),
  checkIn: command({
    writes: 'call',
    script: scriptOf(CHECK_IN_LUA),
    numberOfKeys: 7,
    binaryReply: true,
    invoke: (prefix, { roomId, inc, laneKey, request }: RoomInc & { laneKey: string; request: CheckIn }) => {
      const { keep, keys, lapsing } = request
      let kept: (string | Buffer)[] = ['', '', '']
      if (keep !== undefined) kept = [keep.key, toBuffer(keep.bytes), String(keep.lapsesInMs)]
      return {
        keys: [
          ...cellReadKeys(prefix, { roomId, inc }),
          orderKey(prefix, roomId, inc, laneKey),
          revKey(prefix, roomId, inc),
        ],
        argv: [inc, ...kept, lapsing, ...keys],
      }
    },
    parse: (reply): CheckedIn => checkedIn(reply),
  }),
  readExpiringCells: command({
    writes: false,
    script: scriptOf(READ_EXPIRING_CELLS_LUA),
    numberOfKeys: null,
    binaryReply: true,
    invoke: (prefix, { roomId, inc, keys }: RoomInc & { keys: readonly string[] }) => ({
      keys: [headKey(prefix, roomId), ...keys.map((key) => expiringCellKey(prefix, roomId, inc, key))],
      argv: [inc, ...keys],
    }),
    parse: (reply): ExpiringCellsRead => {
      const found = list(reply)
      if (bytes(found[0]).toString() === 'stale-incarnation') return { kind: 'stale-incarnation' }
      const cells = new Map<string, Uint8Array>()
      eachPair(found, 1, (key, value) => cells.set(bytes(key).toString(), Uint8Array.from(bytes(value))))
      return { kind: 'read', cells }
    },
  }),
  readCellPage: command({
    writes: false,
    script: scriptOf(READ_CELL_PAGE_LUA),
    numberOfKeys: 5,
    binaryReply: true,
    invoke: (
      prefix,
      {
        roomId,
        inc,
        cellPrefix,
        after,
        pageSize,
        beside,
      }: RoomInc & { cellPrefix: string; after?: string; pageSize: number; beside?: CellsBeside },
    ) => {
      let from: string
      if (after === undefined) from = `[${cellPrefix}`
      else from = `(${after}`
      return {
        keys: cellReadKeys(prefix, { roomId, inc }),
        argv: [inc, from, cellPrefix, String(pageSize), ...besideArgv(beside)],
      }
    },
    parse: (reply) => cellsRead(reply),
  }),
  laneStart: command({
    writes: false,
    ...startRead(LANE_START_LUA),
    numberOfKeys: 2,
    binaryReply: true,
    invoke: (prefix, source: RoomSubscriptionSource & { laneKey: string }) => {
      const { key, field } = laneOrder(prefix, source, source.laneKey)
      return { keys: [headKey(prefix, source.roomId), key], argv: [source.inc, field ?? ''] }
    },
    parse: (reply, { roomId, laneKey }): Starts | null => {
      if (reply === null) return null
      const [authority, ended, mark] = list(reply)
      const record = bytes(mark)
      const starts = new Map<string, LaneRecord>()
      if (record.byteLength > 0) starts.set('', decodeLaneOrder(record, laneWhere(roomId, laneKey)))
      return { authority: bytes(authority).toString(), ended: number(ended) === 1, starts }
    },
  }),
  memberLaneStarts: command({
    writes: false,
    ...startRead(MEMBER_LANE_STARTS_LUA),
    numberOfKeys: 2,
    binaryReply: true,
    invoke: (prefix, { roomId, inc, member, cursor }: RoomInc & { member: string; cursor: string }) => ({
      keys: [headKey(prefix, roomId), memberOrderKey(prefix, roomId, inc, member)],
      argv: [inc, cursor],
    }),
    parse: (
      reply,
      { roomId },
    ): StartRead<{
      cursor: string
      starts: Array<[string, LaneRecord]>
    }> | null => {
      if (reply === null) return null
      const [authority, ended, page] = list(reply)
      const [cursor, fields] = twoOf(list(page))
      const starts: Array<[string, LaneRecord]> = []
      eachPair(list(fields), 0, (lane, record) => {
        const laneKey = bytes(lane).toString()
        starts.push([laneKey, decodeLaneOrder(bytes(record), laneWhere(roomId, laneKey))])
      })
      return {
        authority: bytes(authority).toString(),
        ended: number(ended) === 1,
        read: { cursor: bytes(cursor).toString(), starts },
      }
    },
  }),
  trackLanes: command({
    writes: false,
    ...startRead(TRACK_LANES_LUA),
    numberOfKeys: 3,
    invoke: (prefix, { roomId, inc, track, cursor }: RoomInc & { track: string; cursor: string }) => ({
      keys: [headKey(prefix, roomId), trackLanesKey(prefix, roomId, inc, track), leftLanesKey(prefix, roomId, inc)],
      argv: [inc, cursor, `:${encodeURIComponent(track)}`],
    }),
    parse: (reply): StartRead<{ cursor: string; lanes: string[] }> | null => {
      if (reply === null) return null
      const [authority, ended, page, left] = list(reply)
      const [cursor, lanes] = twoOf(list(page))
      return {
        authority: text(authority),
        ended: number(ended) === 1,
        read: { cursor: text(cursor), lanes: [...texts(lanes), ...texts(left)] },
      }
    },
  }),
  laneMarks: command({
    writes: false,
    ...startRead(LANE_MARKS_LUA),
    numberOfKeys: null,
    binaryReply: true,
    invoke: (
      prefix,
      {
        roomId,
        inc,
        lanes,
        kit,
      }: RoomInc & {
        lanes: readonly string[]
        kit: RoomPlaneKit
      },
    ) => ({
      keys: [
        headKey(prefix, roomId),
        ...lanes.map((laneKey) => memberOrderKey(prefix, roomId, inc, binaryLaneOf(kit, laneKey).member)),
      ],
      argv: [inc, ...lanes],
    }),
    parse: (reply, { roomId, lanes }): StartRead<Array<LaneRecord | null>> | null => {
      if (reply === null) return null
      const [authority, ended, records] = list(reply)
      return {
        authority: bytes(authority).toString(),
        ended: number(ended) === 1,
        read: list(records).map((record, i) => {
          const mark = bytes(record)
          if (mark.byteLength === 0) return null
          const laneKey = lanes[i]
          assert(laneKey !== undefined, 'Lane marks script returned more marks than lanes')
          return decodeLaneOrder(mark, laneWhere(roomId, laneKey))
        }),
      }
    },
  }),
  broadcastStart: command({
    // It sets the key's mark where none is; as a former master's read, it writes nothing.
    writes: 'call',
    ...startRead(BROADCAST_START_LUA),
    numberOfKeys: 1,
    binaryReply: true,
    invoke: (prefix, route: BroadcastRoute) => ({
      keys: [broadcastSequenceKey(prefix, route.key)],
      argv: [],
    }),
    // The lane of a route counts its kind's publishes, in which a hole is a lost message.
    parse: (reply, { key, kind }): Starts => {
      const [authority, record] = twoOf(bytesList(reply))
      const starts = new Map<string, LaneRecord>()
      if (record.byteLength > 0) {
        starts.set('', decodeBroadcastOrder(record, kind, `the Broadcast key '${key}'`))
      }
      return { authority: authority.toString(), ended: false, starts }
    },
  }),
  keptAfter: command({
    writes: false,
    script: scriptOf(KEPT_AFTER_LUA),
    numberOfKeys: 2,
    binaryReply: true,
    invoke: (_prefix, { keys, after }: { keys: KeptKeys; after: number }) => ({ keys, argv: [String(after)] }),
    parse: (reply): KeptAfter => {
      const [before, frames] = twoOf(list(reply))
      if (before === null) return { before, frames: [] }
      return { before: decodeCommit(bytes(before), 0), frames: bytesList(frames) }
    },
  }),
  keptOrderings: command({
    writes: false,
    script: scriptOf(KEPT_ORDERINGS_LUA),
    numberOfKeys: 2,
    binaryReply: true,
    invoke: (_prefix, { lane, ids }: { lane: KeptLane; ids: readonly Buffer[] }) => ({
      keys: lane.kept,
      argv: [String(FRAME_AT[lane.kind]), ...ids],
    }),
    parse: (reply): Buffer[] => bytesList(reply),
  }),
  dropPage: command({
    writes: 'call',
    script: scriptOf(DROP_PAGE_LUA),
    numberOfKeys: null,
    invoke: (prefix, { roomId, inc, keys, kit }: RoomInc & { keys: readonly string[]; kit: RoomPlaneKit }) => {
      const drop = [headKey(prefix, roomId)]
      const keep: string[] = []
      const order = orderKey(prefix, roomId, inc, '')
      const member = memberOrderKey(prefix, roomId, inc, '')
      const track = trackLanesKey(prefix, roomId, inc, '')
      const left = leftLanesKey(prefix, roomId, inc)
      const tellsWhatWasMissed = (key: string) => {
        if (key.startsWith(order)) return kit.isMessageLane(kit.decodeLaneKey(key.slice(order.length)))
        return key === left || key.startsWith(member) || key.startsWith(track)
      }
      for (const key of keys) {
        if (tellsWhatWasMissed(key)) keep.push(key)
        else drop.push(key)
      }
      return { keys: [...drop, ...keep], argv: [inc, String(drop.length), String(keptMsMax())] }
    },
    parse: (reply) => reply === 1,
  }),
  dropIncarnation: command({
    writes: 'call',
    script: scriptOf(DROP_INCARNATION_LUA),
    numberOfKeys: 3,
    invoke: (prefix, { roomId, inc }: RoomInc) => ({
      keys: [
        incarnationInvalidationChannel(prefix, roomId, inc),
        incarnationKeysKey(prefix, roomId, inc),
        headKey(prefix, roomId),
      ],
      argv: [inc],
    }),
    parse: (reply) => reply === 1,
  }),
  cellsExchange: command({
    writes: 'call',
    script: scriptOf(CELLS_EXCHANGE_LUA),
    numberOfKeys: 7,
    invoke: (prefix, { roomId, inc, exchange }: RoomInc & { exchange: CellsExchange }) => {
      const { counts = [] } = exchange
      return {
        keys: cellWriteKeys(prefix, { roomId, inc }),
        argv: [
          inc,
          String(exchange.mutations.length),
          String(exchange.expect.length),
          String(counts.length),
          ...exchange.mutations.flatMap(({ key, bytes, lapsesInMs }) => {
            if (bytes === null) return [key, 'del', '', '']
            return [key, 'set', toBuffer(bytes), String(lapsesInMs ?? '')]
          }),
          ...exchange.expect.flatMap(({ key, version }) => [key, version ?? '']),
          ...countsArgv(counts),
        ],
      }
    },
    parse: (reply): CellsExchangeResult => {
      const counted = list(reply)
      const tag = counted[0]
      if (tag === 'conflict' || tag === 'stale-incarnation') return { kind: tag }
      assert(tag === 'committed', 'Cells exchange script returned an unexpected reply')
      return { kind: 'committed', counters: countersOf(counted) }
    },
  }),
  commit: command({
    writes: 'message',
    script: scriptOf(COMMIT_LUA),
    packed: scriptOf(packedLua(COMMIT_LUA)),
    numberOfKeys: Object.keys(COMMIT_KEYS).length,
    invoke: commitInvocation,
    parse: (reply, { required }): CommitOutcome => {
      const parsed = commitReply(json(reply))
      if (parsed.kind !== 'stale-cell') return parsed
      const key = required?.keys[parsed.index]
      assert(key !== undefined)
      return { kind: 'stale-cell', key }
    },
  }),
  operation: command({
    writes: 'call',
    script: scriptOf(OPERATION_LUA),
    numberOfKeys: null,
    invoke: (prefix, { roomId, inc, writes, reads, members, commit, kit }: OperationInput) => {
      const semanticLaneKey = kit.encodeLaneKey({ kind: 'semantic' })
      const keys: string[] = []
      keys[OPERATION_KEYS.head] = headKey(prefix, roomId)
      keys[OPERATION_KEYS.rev] = revKey(prefix, roomId, inc)
      keys[OPERATION_KEYS.incarnationKeys] = incarnationKeysKey(prefix, roomId, inc)
      keys[OPERATION_KEYS.cellIndex] = cellIndexKey(prefix, roomId, inc)
      keys[OPERATION_KEYS.cellValues] = cellValuesKey(prefix, roomId, inc)
      keys[OPERATION_KEYS.cellVersions] = cellVersionsKey(prefix, roomId, inc)
      keys[OPERATION_KEYS.retainedLanes] = retainedLanesKey(prefix, roomId, inc)
      keys[OPERATION_KEYS.semanticRetained] = retainedKey(prefix, roomId, inc, semanticLaneKey)
      keys[OPERATION_KEYS.retainedOwners] = retainedOwnersKey(prefix, roomId, inc)
      keys[OPERATION_KEYS.cellLapses] = cellLapsesKey(prefix, roomId, inc)
      keys[OPERATION_KEYS.leftLanes] = leftLanesKey(prefix, roomId, inc)
      const keysAt = (...added: string[]) => keys.push(...added) - added.length + 1
      const argv: (string | Buffer)[] = [inc, '']
      const mutations = writes.mutations.map(({ key, bytes, lapsesInMs }): OperationPacket['mutations'][number] => {
        if (bytes === null) return [key, 0]
        argv.push(toBuffer(bytes))
        if (lapsesInMs === undefined) return [key, argv.length]
        return [key, argv.length, lapsesInMs]
      })
      const retained = members
        .flatMap(({ retained }) => retained)
        .map((laneKey): [string, number] => {
          const { member, track } = binaryLaneOf(kit, laneKey)
          const at = keysAt(
            retainedKey(prefix, roomId, inc, laneKey),
            retainedOfKey(prefix, roomId, inc, member),
            retainedOfTrackKey(prefix, roomId, inc, track),
          )
          return [laneKey, at]
        })
      const trackLanes: OperationPacket['trackLanes'] = []
      for (const laneKey of members.flatMap(({ lanes }) => lanes)) {
        const lane = kit.decodeLaneKey(laneKey)
        if (lane.kind !== 'binary') continue
        trackLanes.push([laneKey, keysAt(trackLanesKey(prefix, roomId, inc, lane.track))])
      }
      const expiring = writes.expiring.map(({ key, bytes, ttlMs }): [number, number, number] => {
        argv.push(toBuffer(bytes))
        return [argv.length, ttlMs, keysAt(expiringCellKey(prefix, roomId, inc, key))]
      })
      let commitAt: OperationPacket['commit'] = []
      if (commit !== null) {
        const { laneKey, channels, payload, message, fenceToken } = commit
        assertCommittable({ lane: kit.OPERATION_COMMIT_LANE, payload, kit })
        commitAt = [keysAt(orderKey(prefix, roomId, inc, laneKey), channels.lane), argv.length + 1]
        argv.push(payload, fenceToken, message.id)
      }
      const packet: OperationPacket = {
        expect: [...reads],
        members: members.map(({ member, lanes, retained }) => [
          member,
          lanes.length,
          retained.length,
          keysAt(memberOrderKey(prefix, roomId, inc, member), retainedOfKey(prefix, roomId, inc, member)),
        ]),
        keptMs: keptMsMax(),
        semantic: semanticLaneKey,
        prefixes: writes.prefixes,
        mutations,
        counts: writes.counts.map(({ key, delta, create }) => [key, delta, create === true]),
        retained,
        trackLanes,
        expiring,
        commit: commitAt,
      }
      argv[1] = JSON.stringify(packet)
      return { keys, argv, message: commit?.message }
    },
    parse: (reply): OperationOutcome => {
      if (typeof reply === 'string') {
        const parsed = json(reply)
        assert(isObject(parsed), 'Operation script returned an unexpected reply')
        const { kind } = parsed
        assert(kind === 'conflict' || kind === 'stale-incarnation', 'Operation script returned an unexpected reply')
        return { kind }
      }
      const counted = list(reply)
      const counters = countersOf(counted)
      const committed = json(counted[0])
      if (committed === null) return { kind: 'done', counters, commit: null }
      const commit = commitReply(committed)
      assert(commit.kind === 'accepted', 'Operation script refused its commit past its first write')
      return { kind: 'done', counters, commit }
    },
  }),
  directoryPut: command({
    writes: 'call',
    script: scriptOf(DIRECTORY_PUT_LUA),
    numberOfKeys: 3,
    invoke: (prefix, { roomId, listing, checkAt, minDelayMs }: DirectoryPutInput) => {
      let checkAtArg = ''
      if (checkAt !== Infinity) checkAtArg = String(checkAt)
      return {
        keys: directoryWriteKeys(prefix),
        argv: [roomId, listing, checkAtArg, String(minDelayMs)],
      }
    },
    parse: () => {},
  }),
  directoryDelete: command({
    writes: 'call',
    script: scriptOf(DIRECTORY_DELETE_LUA),
    numberOfKeys: 3,
    invoke: (prefix, { roomId, listing }: { roomId: string; listing: string }) => ({
      keys: directoryWriteKeys(prefix),
      argv: [roomId, listing],
    }),
    parse: () => {},
  }),
  serverSigns: command({
    writes: 'call',
    script: scriptOf(SERVER_SIGNS_LUA),
    numberOfKeys: null,
    invoke: (prefix, { own, signMs, servers }: ServerSignsInput) => ({
      keys: [own ?? '', ...servers].map((server) => serverSignKey(prefix, server)),
      argv: [own ?? '', String(signMs), ...servers],
    }),
    parse: (reply) => new Set(list(reply).map(text)),
  }),
  directoryDue: command({
    writes: false,
    script: scriptOf(DIRECTORY_DUE_LUA),
    numberOfKeys: 2,
    invoke: (prefix, { limit }: { limit: number }) => ({
      keys: [directoryChecksKey(prefix), directoryTagsKey(prefix)],
      argv: [String(limit)],
    }),
    parse: (reply) => {
      const entries: { roomId: string; listing: string }[] = []
      eachPair(list(reply), 0, (roomId, listing) =>
        entries.push({
          roomId: text(roomId),
          listing: text(listing),
        }),
      )
      return entries
    },
  }),
}

/** A head as the scripts store it, JSON: `rev`, `state`, `config` in base64, `inc`, a
 *  `lease` whose `until` was minted from Redis TIME, and `exp`. */
function publicHead(stored: unknown): RoomHead {
  assert(isObject(stored), 'A stored head is not an object')
  const { rev, state, config, inc, lease, exp } = stored
  assert(typeof rev === 'string' && typeof config === 'string', 'A stored head has no revision or config')
  assert(state === 'open' || state === 'closing' || state === 'closed', 'A stored head has no state')
  assert(inc === undefined || typeof inc === 'string', "A stored head's incarnation is not text")
  const head: RoomHead = {
    rev,
    currentInc: inc ?? null,
    state,
    config: Uint8Array.from(Buffer.from(config, 'base64')),
  }
  if (lease !== undefined) {
    assert(isObject(lease) && typeof lease.id === 'string' && typeof lease.until === 'number', "A stored head's lease")
    head.closeLease = { id: lease.id, until: lease.until }
  }
  if (exp !== undefined) {
    assert(typeof exp === 'number', "A stored head's expiry is not a number")
    head.expiresAt = exp
  }
  return head
}

/** The commit script's JSON reply. */
function commitReply(reply: unknown): CommitReply {
  assert(isObject(reply), 'Commit script returned an unexpected reply')
  const { kind, index, seq, timestamp, unheard } = reply
  if (kind === 'stale-incarnation') return { kind }
  if (kind === 'stale-cell') {
    assert(typeof index === 'number', 'Commit script returned a stale cell with no index')
    return { kind, index }
  }
  assert(
    kind === 'accepted' && typeof seq === 'number' && typeof timestamp === 'number',
    'Commit script returned an unexpected reply',
  )
  if (unheard === true) return { kind, seq, timestamp, unheard }
  return { kind, seq, timestamp }
}

/** The counters a write script returns after its first item, three items each: its
 *  key, its value and when it changed. */
function countersOf(counted: readonly unknown[]): Map<string, CellCounter> {
  const counters = new Map<string, CellCounter>()
  eachTriple(counted, 1, (key, value, changedAt) =>
    counters.set(text(key), { value: number(value), changedAt: number(changedAt) }),
  )
  return counters
}

/** The next head as the script reads it, with the revision its caller minted. */
function encodeNext(next: HeadNext): string {
  const { head, ttlMs } = next
  const payload: Record<string, unknown> = {
    rev: head.rev,
    state: head.state,
    config: toBuffer(head.config).toString('base64'),
  }
  if (head.currentInc !== null) payload.inc = head.currentInc
  if (head.closeLease !== undefined) {
    payload.lease = { id: head.closeLease.id, durationMs: head.closeLease.durationMs }
  }
  if (ttlMs !== undefined) payload.ttlMs = ttlMs
  return JSON.stringify(payload)
}

function checkedIn(reply: unknown): CheckedIn {
  const [kind, now, kept, head, controlSeq, cells, lapsed] = list(reply)
  if (bytes(kind).toString() === 'stale-incarnation') return { kind: 'stale-incarnation' }
  const read = new Map<string, Uint8Array>()
  eachPair(list(cells), 0, (key, value) => read.set(bytes(key).toString(), Uint8Array.from(bytes(value))))
  return {
    kind: 'checked-in',
    now: Number(bytes(now).toString()),
    kept: bytes(kept).toString() === '1',
    head: publicHead(JSON.parse(bytes(head).toString())),
    controlSeq: Number(bytes(controlSeq).toString()),
    cells: read,
    lapsed: new Set(list(lapsed).map((key) => bytes(key).toString())),
  }
}

/** A cells read script's reply: its tag, the time it read at, a full page's last key
 *  (`after`), then each cell's key, value, version and whether it lapsed, followed under a
 *  ':beside' tag by what its reference names (`CELLS_REPLY_LUA`). */
function cellsRead(reply: unknown): CellsRead & { after?: string } {
  const items = list(reply)
  const textAt = (at: number) => bytes(items[at]).toString()
  const [kind, withBeside] = textAt(0).split(':')
  if (kind === 'stale-incarnation') return { kind }
  const read: Extract<CellsRead, { kind: 'read' }> & { after?: string } = {
    kind: 'read',
    cells: new Map(),
    versions: new Map(),
    now: Number(textAt(1)),
    lapsed: new Set(),
  }
  let first = 2
  if (kind === 'more') {
    read.after = textAt(2)
    first = 3
  }
  let stride = 4
  if (withBeside !== undefined) stride = 6
  assert((items.length - first) % stride === 0, 'Cells read script returned an unexpected reply')
  const beside = new Map<string, Uint8Array | null>()
  for (let at = first; at < items.length; at += stride) {
    const key = textAt(at)
    read.cells.set(key, Uint8Array.from(bytes(items[at + 1])))
    read.versions.set(key, textAt(at + 2))
    if (textAt(at + 3) === '1') read.lapsed.add(key)
    if (withBeside === undefined) continue
    const named = textAt(at + 4)
    if (named === 'cell') beside.set(key, Uint8Array.from(bytes(items[at + 5])))
    else if (named !== 'none') beside.set(key, null)
  }
  if (withBeside !== undefined) read.beside = beside
  return read
}

/** The KEYS of a script that writes cells beside the head, as `cellWritesLua` has them. */
function cellWriteKeys(prefix: string, { roomId, inc }: RoomInc): string[] {
  return [
    headKey(prefix, roomId),
    revKey(prefix, roomId, inc),
    incarnationKeysKey(prefix, roomId, inc),
    cellIndexKey(prefix, roomId, inc),
    cellValuesKey(prefix, roomId, inc),
    cellVersionsKey(prefix, roomId, inc),
    cellLapsesKey(prefix, roomId, inc),
  ]
}

/** The KEYS of a script that reads cells, as `CELLS_REPLY_LUA` has them. */
function cellReadKeys(prefix: string, { roomId, inc }: RoomInc): string[] {
  return [
    headKey(prefix, roomId),
    cellIndexKey(prefix, roomId, inc),
    cellValuesKey(prefix, roomId, inc),
    cellVersionsKey(prefix, roomId, inc),
    cellLapsesKey(prefix, roomId, inc),
  ]
}

function directoryWriteKeys(prefix: string): string[] {
  return [directoryIndexKey(prefix), directoryTagsKey(prefix), directoryChecksKey(prefix)]
}

type ServerSignsInput = {
  /** The server that shows its sign, null for one that only asks. */
  own: string | null
  /** How long a sign lasts. */
  signMs: number
  /** The servers it asks for. */
  servers: string[]
}

/** Each count as its script's arguments: its key, its delta, and `'1'` where it creates
 *  the key, else `''`. */
function countsArgv(counts: readonly CellCount[]): string[] {
  const argv: string[] = []
  for (const { key, delta, create } of counts) {
    if (create) argv.push(key, String(delta), '1')
    else argv.push(key, String(delta), '')
  }
  return argv
}

/** A beside as its script's arguments: `'1'`, then its `of` (empty for every key),
 *  reference and target; `''` and three `''` for none. */
function besideArgv(beside: CellsBeside | undefined): [string, string, string, string] {
  if (beside === undefined) return ['', '', '', '']
  return ['1', beside.of, beside.reference, beside.target]
}

/** A copy, as a request may go past the call: while the client connects, on a
 *  TRYAGAIN retry, or resent after NOSCRIPT. */
function toBuffer(bytes: Uint8Array): Buffer {
  return Buffer.from(bytes)
}

function binaryLaneOf(kit: RoomPlaneKit, laneKey: string): Extract<LaneId, { kind: 'binary' }> {
  const lane = kit.decodeLaneKey(laneKey)
  assert(lane.kind === 'binary')
  return lane
}

/** Refuses a message over Telefunc's ceiling before it reaches Redis, by
 *  the `bytes` its app published. */
function assertPublishable(bytes: number): void {
  if (bytes <= PUBLISH_MAX_BYTES) return
  throw new ChannelOverflowError(
    `Telefunc's Redis backend takes a message of ${PUBLISH_MAX_BYTES} bytes at most, and this one has ${bytes}`,
  )
}

/** A Room commit's ceiling counts what its publisher published, as a
 *  broadcast's does, and bounds what Room puts beside it, which a sender's
 *  meta can make as large as it is. */
function assertCommittable({ lane, payload, kit }: { lane: LaneId; payload: Uint8Array; kit: RoomPlaneKit }): void {
  if (payload.byteLength <= PUBLISH_MAX_BYTES) return
  const published = kit.publishedBytes(lane, payload)
  assertPublishable(published)
  if (payload.byteLength - published <= ROOM_FRAMING_MAX_BYTES) return
  throw new ChannelOverflowError(
    `Telefunc's Redis backend takes a Room message whose track name and metadata take ${ROOM_FRAMING_MAX_BYTES} bytes at most beside its data, and this one's take ${payload.byteLength - published}`,
  )
}

/** What a lane keeps after a place, the oldest first, and the last reliable commit before those it
 *  keeps, null where it keeps none. */
type KeptAfter = { before: Commit | null; frames: Buffer[] }

/** A lane whose messages Redis keeps: `order`'s node keeps them in `kept`. */
type KeptLane = { kind: keyof typeof FRAME_AT; order: string; kept: KeptKeys }

/** By a lane's kind, how many bytes lead a kept frame's ordering frame. */
const FRAME_AT = { room: 0, text: WORD, binary: WORD }

/** A script's `keep_ms` and `list_bytes` (`KEEP_LUA`). */
function keepArgv(keep: Keep | null): [keepMs: string, listBytes: string] {
  if (keep === null) return ['', '0']
  return [String(keep.ms), String(keep.listBytes)]
}

/** COMMIT's KEYS and ARGV. */
function commitInvocation(prefix: string, input: CommitInput): Invocation {
  const { roomId, inc, lane, laneKey, channels } = input
  assertCommittable(input)
  const retained = retainedKey(prefix, roomId, inc, laneKey)
  const indexed = lane.kind === 'binary' && input.retain
  const order = laneOrder(prefix, input, laneKey).key
  let memberRetained = retained
  let trackRetained = retained
  if (indexed) {
    memberRetained = retainedOfKey(prefix, roomId, inc, lane.member)
    trackRetained = retainedOfTrackKey(prefix, roomId, inc, lane.track)
  }
  let trackLanes = order
  if (lane.kind === 'binary') trackLanes = trackLanesKey(prefix, roomId, inc, lane.track)
  const keys: string[] = []
  keys[COMMIT_KEYS.head] = headKey(prefix, roomId)
  keys[COMMIT_KEYS.order] = order
  keys[COMMIT_KEYS.retained] = retained
  keys[COMMIT_KEYS.channel] = channels.lane
  keys[COMMIT_KEYS.incarnationKeys] = incarnationKeysKey(prefix, roomId, inc)
  keys[COMMIT_KEYS.cellValues] = cellValuesKey(prefix, roomId, inc)
  keys[COMMIT_KEYS.everyTrackChannel] = channels.everyTrack ?? channels.lane
  keys[COMMIT_KEYS.memberRetained] = memberRetained
  keys[COMMIT_KEYS.trackRetained] = trackRetained
  keys[COMMIT_KEYS.everyMemberChannel] = channels.everyMember ?? channels.lane
  keys[COMMIT_KEYS.trackLanes] = trackLanes
  keys[COMMIT_KEYS.retainedLanes] = retainedLanesKey(prefix, roomId, inc)
  keys[COMMIT_KEYS.retainedOwners] = retainedOwnersKey(prefix, roomId, inc)
  const [kept, keptOlder] = keptKeys(prefix, roomId, inc, laneKey)
  keys[COMMIT_KEYS.kept] = kept
  keys[COMMIT_KEYS.keptOlder] = keptOlder
  const argv: (string | Buffer)[] = []
  argv[COMMIT_ARGS.inc] = inc
  argv[COMMIT_ARGS.laneKind] = lane.kind
  argv[COMMIT_ARGS.closingLease] = input.closingLease ?? ''
  if (input.retain) argv[COMMIT_ARGS.retain] = '1'
  else argv[COMMIT_ARGS.retain] = '0'
  argv[COMMIT_ARGS.payload] = input.payload
  argv[COMMIT_ARGS.fenceToken] = input.fenceToken
  argv[COMMIT_ARGS.laneKey] = laneKey
  argv[COMMIT_ARGS.owner] = input.owner ?? ''
  const { keys: required = [], beside } = input.required ?? {}
  const [besideFlag, of, reference, target] = besideArgv(beside)
  argv[COMMIT_ARGS.requiredBeside] = besideFlag
  argv[COMMIT_ARGS.requiredOf] = of
  argv[COMMIT_ARGS.requiredReference] = reference
  argv[COMMIT_ARGS.requiredTarget] = target
  argv[COMMIT_ARGS.id] = input.message.id
  const [keepMs, listBytes] = keepArgv(input.keep)
  argv[COMMIT_ARGS.keepMs] = keepMs
  argv[COMMIT_ARGS.listBytes] = listBytes
  for (const key of required) argv.push(key)
  return { keys, argv, message: input.message }
}
