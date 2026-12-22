export {
  REDIS_DELIVERY_FENCE_BYTE,
  REDIS_DELIVERY_FENCE_TOKEN_LENGTH,
  LANE_PAGE_SIZE,
  REDIS_COMMANDS,
  assertCommittable,
}
export type { CommitInput, CommitReply, RedisCommand }

// Every Lua script and the one command table that registers and invokes them.

import type { BroadcastPayload, BroadcastRoute } from 'telefunc/__internal'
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
  ExpiringCellsRead,
  RequiredCells,
  RoomPlaneKit,
  StaleCommit,
  StaleIncarnation,
} from '@telefunc/room/backend'
import { assert } from './assert.js'
import { bytes, bytesList, eachPair, eachTriple, json, list, number, text, texts, twoOf } from './replies.js'
import {
  decodeBroadcastOrder,
  decodeLaneOrder,
  drawCommitId,
  laneWhere,
  type LaneStart,
  type StartRead,
} from './orderRecord.js'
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
  expiringCellKey,
  incarnationInvalidationChannel,
  incarnationKeysKey,
  headKey,
  memberOrderKey,
  orderKey,
  retainedKey,
  retainedLanesKey,
  retainedOwnersKey,
  retainedOfKey,
  retainedOfTrackKey,
  revKey,
  trackLanesKey,
  type CommitChannels,
  type FenceTokens,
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
 *  lapsed from lost (`START_HEAD_LUA`). */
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

/** What a write script expects a key of its call to hold: the types Telefunc keeps there,
 *  `|`-separated, or `channel` for a Pub/Sub channel, which no key stands for. */
type Hold = string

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
// (a Lua error's text comes after `ERR`), and the backend tells it 'not-run'.

const TF_MAX_INTEGER = Number.MAX_SAFE_INTEGER

/** Lua that refuses the call: `word`, then `detail`, a Lua string
 *  expression only the refusal evaluates. */
function refuseLua(word: 'WRONGTYPE' | 'ERR', detail: string): string {
  return `error({ err = 'TFNOTRUN ${word} ' .. ${detail} })`
}

/** Lua that refuses where the key `key` names holds a type other than
 *  `holds`, the types a `Hold` names. */
function holdsCheckLua(key: string, holds: Hold): string {
  const types = holds.split('|')
  const other = types.map((type) => ` and held ~= '${type}'`).join('')
  const detail = `${key} .. ' holds a ' .. held .. ' where Telefunc keeps a ${types.join(' or ')}'`
  return `do
  local held = redis.call('TYPE', ${key}).ok
  if held ~= 'none'${other} then ${refuseLua('WRONGTYPE', detail)} end
end`
}

/** Lua that checks `reply`, a Lua name holding what `redis.pcall` answered for the first
 *  command on the key `key` names: WRONGTYPE refuses with `holdsCheckLua`'s words where
 *  the key holds a type other than `holds`, and with `otherwise`, a Lua string
 *  expression, where it holds another of them than the command takes. Any other error
 *  reply is raised as it came, so an ACL's refusal reads as Redis wrote it. */
function heldReplyLua(reply: string, holds: Hold, key: string, otherwise?: string): string {
  let otherwiseLua: string
  if (otherwise === undefined) otherwiseLua = `error(${reply})`
  else otherwiseLua = refuseLua('WRONGTYPE', otherwise)
  return `if type(${reply}) == 'table' and ${reply}.err then
  if string.sub(${reply}.err, 1, 10) ~= 'WRONGTYPE ' then error(${reply}) end
  ${holdsCheckLua(key, holds)}
  ${otherwiseLua}
end`
}

const LOCAL_PREFIX = /^local /

/** Lua that makes `call`, the first command on the key `key` names, with its
 *  arguments as Lua expressions, by `redis.pcall` into `target` (a Lua name, `local`
 *  or not), checked by `heldReplyLua`. */
function heldCallLua(target: string, holds: Hold, call: string, key: string): string {
  return `${target} = redis.pcall(${call})
${heldReplyLua(target.replace(LOCAL_PREFIX, ''), holds, key)}`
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
// and its lane predecessor's, then the payload. What goes before it is built into the
// same string, as each concatenation copies the payload.
const u64Words = (n: string) => `math.floor(${n} / 4294967296), ${n} % 4294967296`
const REDIS_ORDERING_FRAME_LUA = `
local function tf_u64(n)
  return struct.pack('>I4I4', ${u64Words('n')})
end
local function tf_ordering_frame(before, seq, ts, id, prev, payload)
  return before .. tf_u64(seq) .. tf_u64(ts) .. id .. prev .. payload
end
`

// Order records, packed little-endian, which `decodeOrderRecord()` reads: a Room lane's
// '<dc8>', its last commit's place and id; a Broadcast key's '<dddc8c8>', its seq, each
// kind's place, and the id of each kind's last publish. An id is the 8 bytes its
// publisher drew, all zero for none. A record Telefunc didn't write, or one whose next
// count would pass 2^53 - 1, is refused before the script's first write, as any value
// Telefunc didn't write is (`refuseLua`).
const orderRefusal = (key: string) =>
  refuseLua('ERR', `${key} .. " holds no order record Telefunc writes, or one at the last safe integer"`)
const countOk = (n: string) => `${n} == math.floor(${n}) and ${n} >= 0 and ${n} < 9007199254740991`
// A missing Broadcast record (new, evicted or flushed) starts at authority time `time`
// (Redis TIME's pair) in microseconds, above every seq it issued.
const firstSeqOf = (time: string) => `tonumber(${time}[1]) * 1000000 + tonumber(${time}[2])`
// Declares seq, text, binary, text_id and binary_id: the Broadcast record at
// `key`, read and checked, or a missing one's start at `time`. A record the check
// refuses ends the script with its refusal.
const broadcastOrderOf = (key: string, time: string) => `
local seq, text, binary, text_id, binary_id
do
  local no_id = string.rep('\\0', 8)
  seq, text, binary, text_id, binary_id = ${firstSeqOf(time)}, 0, 0, no_id, no_id
  ${heldCallLua('local raw', 'string', `'GET', ${key}`, key)}
  if raw then
    if #raw ~= 40 then ${orderRefusal(key)} end
    seq, text, binary, text_id, binary_id = struct.unpack('<dddc8c8', raw)
    if not (${countOk('seq')} and ${countOk('text')} and ${countOk('binary')} and seq >= text + binary
      and (text == 0) == (text_id == no_id) and (binary == 0) == (binary_id == no_id)) then
      ${orderRefusal(key)}
    end
  end
end`
// Declares tf_lane_order(raw): a Room lane's record decoded, place and id, 0 and no id
// for none, nil for one that `orderRefusal` refuses.
const ORDER_RECORD_LUA = `
local function tf_lane_order(raw)
  local no_id = string.rep('\\0', 8)
  if not raw then return 0, no_id end
  if #raw ~= 16 then return nil end
  local place, id = struct.unpack('<dc8', raw)
  if not (${countOk('place')}) or (place == 0) ~= (id == no_id) then return nil end
  return place, id
end
`

// Broadcast publish: next per-key seq, then one PUBLISH of this publish's place among the
// key's publishes of its kind (two u32 big-endian words, from 1) and the ordering frame,
// with its id and its kind's last publish's.
//   KEYS: [1]=order (ORDER_RECORD_LUA's Broadcast record) [2]=channel ARGV: [1]=payload
//   [2]=kind ('text'|'binary') [3]=its id
// It runs on every publish, so it defines no function: its parts are built in.
const PUBLISH_HOLDS = ['string', 'channel'] as const
const PUBLISH_LUA = `
local t = redis.call('TIME')
local ts = ${msOfTime('t')}${broadcastOrderOf('KEYS[1]', 't')}
seq = seq + 1
local place, prev
if ARGV[2] == 'text' then
  text, prev, text_id = text + 1, text_id, ARGV[3]
  place = text
else
  binary, prev, binary_id = binary + 1, binary_id, ARGV[3]
  place = binary
end
${allowedCall("'PUBLISH', KEYS[2], ''")}
redis.call('SET', KEYS[1], struct.pack('<dddc8c8', seq, text, binary, text_id, binary_id))
redis.call('PUBLISH', KEYS[2],
  struct.pack('>I4I4I4I4I4I4', ${u64Words('place')}, ${u64Words('seq')}, ${u64Words('ts')}) .. ARGV[3] .. prev .. ARGV[1])
return {seq, ts}
`

// Writes a cell at `version`, lapsing at `lapses_at` (authority time) or never with none,
// or deletes it with no value; counts a counter cell, appending its key, value and
// changedAt to `reply` (see CellCount).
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
  else
    redis.call('HDEL', KEYS[5], key)
    redis.call('HDEL', KEYS[6], key)
    redis.call('ZREM', KEYS[4], key)
  end
  if value then
    redis.call('HSET', ${lapses}, key, lapses_at and string.format('%.0f', lapses_at) or '')
  else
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
  reply[#reply + 1] = key
  reply[#reply + 1] = string.format('%d', counter.value)
  reply[#reply + 1] = string.format('%d', counter.changedAt)
end
`
}

// HEAD EXCHANGE: compares by form, then stores the next head, and counts a
// create's cells in its incarnation.
//   KEYS: [1]=head, and with counts [2]=rev [3]=incarnation-keys [4]=cell-index
//   [5]=values [6]=versions [7]=lapses of
//         the next head's incarnation
//   ARGV: [1]=HeadExpectation JSON {form,rev?,lease?}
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
if #KEYS > 1 then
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
if #KEYS > 1 then
  local version = redis.call('INCR', KEYS[2])
  for at = 3, #ARGV, 3 do tf_count(ARGV[at], tonumber(ARGV[at + 1]), ARGV[at + 2] == '1', version, now, {}) end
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
// absent or lapsed, so a reply's tag ends ':beside'.
const CELLS_REPLY_LUA = `
local function tf_lapsed(key, now)
  local raw_lapse = redis.call('HGET', KEYS[5], key)
  ${lapsedLua('lapsed', 'raw_lapse', 'now', "KEYS[5] .. ' of ' .. key")}
  return lapsed
end
local function tf_cells_reply(reply, keys, first, now, beside, of, reference, target)
  beside = beside == '1'
  if beside then reply[1] = reply[1] .. ':beside' end
  for i = first, #keys do
    local value = redis.call('HGET', KEYS[3], keys[i])
    if value then
      reply[#reply + 1] = keys[i]
      reply[#reply + 1] = value
      reply[#reply + 1] = redis.call('HGET', KEYS[4], keys[i])
      reply[#reply + 1] = tf_lapsed(keys[i], now) and '1' or '0'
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
          if cell and tf_lapsed(target .. named, now) then cell = false end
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
`

// A start read's head check, which goes on only where the stored head names the
// incarnation ARGV[1] open. It replies 'ended' where the head names it otherwise
// or among those it replaced (closed, lapsed or recreated), and nil where it
// doesn't, as after Redis lost its data.
const START_HEAD_LUA = `local stored = tf_head(redis.call('GET', KEYS[1]), KEYS[1])
local head = tf_live(stored, tf_now())
if not head or head.state ~= 'open' or head.inc ~= ARGV[1] then
  if not stored then return false end
  if stored.inc == ARGV[1] then return 'ended' end
  for _, inc in ipairs(stored.ended or {}) do
    if inc == ARGV[1] then return 'ended' end
  end
  return false
end`

// Read once SUBSCRIBE is acknowledged: a lane subscription is live only while its
// incarnation is the open head, so one closed or dropped during establishment is never
// reported ready, and its frames start after its lane's last commit.
//   KEYS: [1]=head [2]=order: the order hash of an inbox or binary lane's member, or
//   another lane's own key ARGV: [1]=inc [2]=an inbox or binary lane's key, or ''
//   Reply: 'ended' or nil as START_HEAD_LUA's, else {authority, the lane's order
//   record or '' before its first commit}
const LANE_START_LUA = `${HEAD_PRELUDE}${AUTHORITY_LUA}
local authority, refusal = tf_authority()
if not authority then return refusal end
${START_HEAD_LUA}
local mark
if ARGV[2] == '' then mark = redis.call('GET', KEYS[2]) else mark = redis.call('HGET', KEYS[2], ARGV[2]) end
return {authority, mark or ''}
`

// A page of a member's lanes' last commits, inbox included, read as LANE_START_LUA reads
// one lane's, for its every-track subscription.
//   KEYS: [1]=head [2]=the member's order hash ARGV: [1]=inc [2]=HSCAN
//   cursor Reply: 'ended' or nil as START_HEAD_LUA's, else {authority, {next
//   cursor, {lane key, order record, ...}}}
const MEMBER_LANE_STARTS_LUA = `${HEAD_PRELUDE}${AUTHORITY_LUA}
local authority, refusal = tf_authority()
if not authority then return refusal end
${START_HEAD_LUA}
return {authority, redis.call('HSCAN', KEYS[2], ARGV[2], 'COUNT', ${LANE_PAGE_SIZE})}
`

// A page of a track's binary lanes that have a commit, read as LANE_START_LUA reads one lane,
// for its every-member subscription.
//   KEYS: [1]=head [2]=the track's lane set
//   ARGV: [1]=inc [2]=SSCAN cursor
//   Reply: 'ended' or nil as START_HEAD_LUA's, else {authority, {next cursor, {lane key, ...}}}
const TRACK_LANES_LUA = `${HEAD_PRELUDE}${AUTHORITY_LUA}
local authority, refusal = tf_authority()
if not authority then return refusal end
${START_HEAD_LUA}
return {authority, redis.call('SSCAN', KEYS[2], ARGV[2], 'COUNT', ${LANE_PAGE_SIZE})}
`

// Each binary lane's last commit, '' for one whose member's order is gone.
//   KEYS: [1..]=each lane's member's order hash
//   ARGV: [1..]=the lane keys, in KEYS's order
//   Reply: {authority, {mark, ...}}
const LANE_MARKS_LUA = `${AUTHORITY_LUA}
local authority, refusal = tf_authority()
if not authority then return refusal end
local marks = {}
for i = 1, #KEYS do marks[i] = redis.call('HGET', KEYS[i], ARGV[i]) or '' end
return {authority, marks}
`

// Read once SUBSCRIBE is acknowledged: a key's frames start after its last publish.
// A key with none starts at authority time in microseconds, as PUBLISH_LUA would
// start it, so its first publish follows.
//   KEYS: [1]=order (ORDER_RECORD_LUA's Broadcast record) Reply: {authority, the record};
//   a former master's, '' where the key has none
const BROADCAST_START_HOLDS = ['string'] as const
const BROADCAST_START_LUA = `${AUTHORITY_LUA}
local authority, refusal = tf_authority()
if not authority then return refusal end
${heldCallLua('local raw', BROADCAST_START_HOLDS[0], `'GET', KEYS[1]`, 'KEYS[1]')}
if raw or tf_former then return {authority, raw or ''} end
local t = redis.call('TIME')
local no_id = string.rep('\\0', 8)
raw = struct.pack('<dddc8c8', ${firstSeqOf('t')}, 0, 0, no_id, no_id)
redis.call('SET', KEYS[1], raw)
return {authority, raw}
`

// A drop goes only while no live head names the incarnation: a caller that read
// another head may come after a turn that named it. Each answers 1 where it dropped, 0
// where the head names the incarnation.

// Drops a page of the incarnation's keys, which the manifest lists.
//   KEYS: [1]=head [2..]=the page's keys
//   ARGV: [1]=inc
// UNLINK takes a key of any type.
const DROP_PAGE_HOLDS = ['string'] as const
const DROP_PAGE_LUA = `${HEAD_PRELUDE}
${headReadLua('KEYS[1]')}
local head = tf_live_head(raw_head, KEYS[1], tf_now())
if head and head.inc == ARGV[1] then return 0 end
redis.call('UNLINK', unpack(KEYS, 2))
return 1
`

// Drops the manifest once its keys are; incarnation ids are never reused,
// so a repeated drop deletes nothing.
//   KEYS: [1]=invalidation-channel [2]=manifest [3]=head ARGV: [1]=inc
// UNLINK takes a key of any type: a manifest of another type is refused before it.
const DROP_INCARNATION_HOLDS = ['channel', 'set', 'string'] as const
const DROP_INCARNATION_LUA = `${ALLOWED_LUA}${HEAD_PRELUDE}
${headReadLua('KEYS[3]')}
local head = tf_live_head(raw_head, KEYS[3], tf_now())
if head and head.inc == ARGV[1] then return 0 end
tf_allowed('PUBLISH', KEYS[1], '')
${holdsCheckLua('KEYS[2]', DROP_INCARNATION_HOLDS[1])}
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
  cellLapses: 13,
} as const

/** COMMIT's ARGV, by index; the required cells' keys follow the last (`RequiredCells`). A
 *  fence token is the channel's local delivery-fence token, or `''`. */
const COMMIT_ARGS = {
  inc: 0,
  laneKind: 1,
  /** `''` unless the close's control commit. */
  closingLease: 2,
  /** `'0'` or `'1'`. */
  retain: 3,
  payload: 4,
  channelFence: 5,
  everyTrackFence: 6,
  laneKey: 7,
  everyMemberFence: 8,
  /** The member a retained frame is from, `''` for none. */
  owner: 9,
  /** The commit's id, `drawCommitId()`'s. */
  id: 10,
  /** The required cells' beside: `'1'`, then its `of`, reference and
   *  target; `''` and three `''` for none. */
  requiredBeside: 11,
  requiredOf: 12,
  requiredReference: 13,
  requiredTarget: 14,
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

/** Where COMMIT's body reads its keys (`K`) and args (`A`, of the Lua table `args`):
 *  COMMIT's own KEYS and ARGV, or the tables OPERATION hands `tf_commit`, which runs past
 *  OPERATION's own writes (`inOperation`). */
type CommitLayout = {
  K: Record<keyof typeof COMMIT_KEYS, string>
  A: Record<keyof typeof COMMIT_ARGS, string>
  args: string
  inOperation: boolean
}
/** Where a commit's checks run: in COMMIT's body before its writes, or in
 *  OPERATION before OPERATION's first write. */
type CheckPhase = 'commit' | 'operation'
const COMMIT_ALONE: CommitLayout = {
  K: COMMIT_KEY,
  A: COMMIT_ARG,
  args: 'ARGV',
  inOperation: false,
}

/** What each of COMMIT's KEYS holds, by `COMMIT_KEYS`' names: an order is a
 *  string, or a member lane's order hash. */
const COMMIT_HOLD = {
  head: 'string',
  order: 'string|hash',
  retained: 'string',
  channel: 'channel',
  incarnationKeys: 'set',
  cellValues: 'hash',
  everyTrackChannel: 'channel',
  memberRetained: 'set',
  trackRetained: 'set',
  everyMemberChannel: 'channel',
  trackLanes: 'set',
  retainedLanes: 'set',
  retainedOwners: 'hash',
  cellLapses: 'hash',
} satisfies Record<keyof typeof COMMIT_KEYS, Hold>
const COMMIT_HOLDS = holdList(COMMIT_KEYS, COMMIT_HOLD)

/** `holds` by the index `table` gives each name. */
function holdList<Name extends string>(table: Record<Name, number>, holds: Record<Name, Hold>): Hold[] {
  const list: Hold[] = []
  for (const name in table) list[table[name]] = holds[name]
  return list
}

/** Lua that reads a lane's order record (`ORDER_RECORD_LUA`'s Room lane record)
 *  at `orderKey`, a member lane's under `laneKey` in the order hash, as
 *  `memberLane` tells, into the locals `place`, `id` and `had`: its last commit's
 *  place and id, 0 and no id with none yet, and whether it has one. A record a
 *  later commit couldn't go on from is refused (`orderRefusal`). As the order's
 *  first command, its read is the order's check. */
function laneOrderLua(orderKey: string, memberLane: string, laneKey: string, [place, id, had]: readonly string[]) {
  return `local ${place}, ${id}, ${had}
do
  local raw
  if ${memberLane} then raw = redis.pcall('HGET', ${orderKey}, ${laneKey}) else raw = redis.pcall('GET', ${orderKey}) end
  ${heldReplyLua('raw', COMMIT_HOLD.order, orderKey, `${orderKey} .. " holds no order Telefunc writes for its lane"`)}
  ${place}, ${id} = tf_lane_order(raw)
  if not ${place} then ${orderRefusal(orderKey)} end
  ${had} = raw ~= false
end`
}

/** The checks of what COMMIT writes after its lane's order
 *  (`ALLOWED_LUA`). Run from OPERATION, past OPERATION's own writes, its
 *  reads and its order's write are checked too. */
function commitAllowedLua(layout: CommitLayout, phase: CheckPhase) {
  const { K, A } = layout
  const memberLane = `(${A.laneKind} == 'inbox' or ${A.laneKind} == 'binary')`
  let operationChecks = ''
  if (phase === 'operation') {
    operationChecks = `tf_allowed('HEXISTS', ${K.cellValues}, '')
if ${memberLane} then
  tf_allowed('HGET', ${K.order}, '')
  tf_allowed('HSET', ${K.order}, '', '')
else
  tf_allowed('GET', ${K.order})
  tf_allowed('SET', ${K.order}, '')
end
`
  }
  return `${operationChecks}tf_allowed('SADD', ${K.incarnationKeys}, '')
tf_allowed('PUBLISH', ${K.channel}, '')
if ${A.laneKind} == 'binary' then
  tf_allowed('SADD', ${K.trackLanes}, '')
  tf_allowed('PUBLISH', ${K.everyTrackChannel}, '')
  tf_allowed('PUBLISH', ${K.everyMemberChannel}, '')
end
if ${A.retain} == '1' then
  tf_allowed('EXISTS', ${K.retained})
  tf_allowed('SET', ${K.retained}, '')
  tf_allowed('SADD', ${K.retainedLanes}, '')
  if ${A.laneKind} == 'binary' then
    tf_allowed('SADD', ${K.memberRetained}, '')
    tf_allowed('SADD', ${K.trackRetained}, '')
  else
    tf_allowed('HSET', ${K.retainedOwners}, '', '')
    tf_allowed('HDEL', ${K.retainedOwners}, '')
  end
end`
}

/** The checks of the keys COMMIT writes after its lane's order that no command before
 *  reads, on the commits that write them (`prev`, a Lua name, tells whether the lane has
 *  a commit yet). Run from OPERATION, past OPERATION's own writes, its head and its
 *  required cells' hash are checked too, unless OPERATION's checks cover them. */
function commitHoldsLua(layout: CommitLayout, prev: string, phase: CheckPhase) {
  const { K, A, args } = layout
  let phaseChecks: string
  if (phase === 'operation') {
    phaseChecks = `if ${K.head} ~= ${OPERATION_KEY.head} then ${holdsCheckLua(K.head, COMMIT_HOLD.head)} end
if #${args} > ${COMMIT_ARGS.requiredCells} then
  ${holdsCheckLua(K.cellValues, COMMIT_HOLD.cellValues)}
  if ${A.requiredBeside} == '1' then ${holdsCheckLua(K.cellLapses, COMMIT_HOLD.cellLapses)} end
end
if ${K.incarnationKeys} ~= ${OPERATION_KEY.incarnationKeys} then
  ${holdsCheckLua(K.incarnationKeys, COMMIT_HOLD.incarnationKeys)}
end
`
  } else {
    phaseChecks = `${holdsCheckLua(K.incarnationKeys, COMMIT_HOLD.incarnationKeys)}
`
  }
  return `${phaseChecks}if not ${prev} and ${A.laneKind} == 'binary' then ${holdsCheckLua(K.trackLanes, COMMIT_HOLD.trackLanes)} end
if ${A.retain} == '1' then
  ${holdsCheckLua(K.retained, COMMIT_HOLD.retained)}
  ${holdsCheckLua(K.retainedLanes, COMMIT_HOLD.retainedLanes)}
  if ${A.laneKind} ~= 'binary' then
    ${holdsCheckLua(K.retainedOwners, COMMIT_HOLD.retainedOwners)}
  else
    ${holdsCheckLua(K.memberRetained, COMMIT_HOLD.memberRetained)}
    ${holdsCheckLua(K.trackRetained, COMMIT_HOLD.trackRetained)}
  end
end`
}

/** COMMIT's body, where `layout` says. Run from OPERATION, its keys are checked before
 *  OPERATION's first write (`commitHoldsLua`). */
function commitLua(layout: CommitLayout) {
  const { K, A, args } = layout
  let holdsLua = ''
  if (!layout.inOperation) holdsLua = commitHoldsLua(layout, 'had_commit', 'commit')
  return `local head_key, order_key, retained_key, channel_key, incarnation_keys_key =
  ${K.head}, ${K.order}, ${K.retained}, ${K.channel}, ${K.incarnationKeys}
local now = tf_now()
${headReadLua('head_key')}
local head = tf_live_head(raw_head, head_key, now)
local ok = false
if head and head.inc == ${A.inc} then
  if ${A.closingLease} == '' then
    ok = (head.state == 'open')
  else
    ok = (${A.laneKind} == 'control' and head.state == 'closing' and head.lease ~= nil
          and head.lease.id == ${A.closingLease} and now <= head.lease['until'])
  end
end
if not ok then return '{"kind":"stale-incarnation"}' end
-- Each required cell is there, and one under the beside's of has a reference whose target is there, not lapsed: a
-- cell's lapse field is there exactly while the cell is.
local required_beside, required_of = ${A.requiredBeside} == '1', ${A.requiredOf}
for i = ${COMMIT_ARGS.requiredCells + 1}, #${args} do
  local key = ${args}[i]
  ${heldCallLua('local present', COMMIT_HOLD.cellValues, `'HEXISTS', ${K.cellValues}, key`, K.cellValues)}
  local held = present == 1
  if held and required_beside and string.sub(key, 1, #required_of) == required_of then
    local named = redis.call('HGET', ${K.cellValues}, ${A.requiredReference} .. string.sub(key, #required_of + 1))
    held = false
    if named then
      local target = ${A.requiredTarget} .. named
      ${heldCallLua('local raw_lapse', COMMIT_HOLD.cellLapses, `'HGET', ${K.cellLapses}, target`, K.cellLapses)}
      ${lapsedLua('lapsed', 'raw_lapse', 'now', `${K.cellLapses} .. ' of ' .. target`)}
      held = raw_lapse ~= false and not lapsed
    end
  end
  if not held then
    return '{"kind":"stale-cell","index":' .. (i - ${COMMIT_ARGS.requiredCells + 1}) .. '}'
  end
end

local member_lane = ${A.laneKind} == 'inbox' or ${A.laneKind} == 'binary'
${laneOrderLua('order_key', 'member_lane', A.laneKey, ['base', 'prev', 'had_commit'])}
local seq = base + 1
${commitAllowedLua(layout, 'commit')}
${holdsLua}
-- tostring keeps only 14 significant digits.
local seq_text = string.format('%.0f', seq)
local ts_text = string.format('%.0f', now)
if member_lane then
  redis.call('HSET', order_key, ${A.laneKey}, struct.pack('<dc8', seq, ${A.id}))
else
  redis.call('SET', order_key, struct.pack('<dc8', seq, ${A.id}))
end
redis.call('SADD', incarnation_keys_key, order_key)
if not had_commit and ${A.laneKind} == 'binary' then
  redis.call('SADD', ${K.trackLanes}, ${A.laneKey})
  redis.call('SADD', incarnation_keys_key, ${K.trackLanes})
end
local frame = tf_ordering_frame('', seq, now, ${A.id}, prev, ${A.payload})
if ${A.retain} == '1' then
  -- A lane holding a retained frame is already indexed: its frame and index entries leave together.
  if redis.call('EXISTS', retained_key) == 0 then
    redis.call('SADD', incarnation_keys_key, retained_key, ${K.retainedLanes})
    redis.call('SADD', ${K.retainedLanes}, ${A.laneKey})
    if ${A.laneKind} == 'binary' then
      redis.call('SADD', ${K.memberRetained}, ${A.laneKey})
      redis.call('SADD', ${K.trackRetained}, ${A.laneKey})
      redis.call('SADD', incarnation_keys_key, ${K.memberRetained}, ${K.trackRetained})
    end
  end
  redis.call('SET', retained_key, frame)
  if ${A.laneKind} ~= 'binary' then
    if ${A.owner} == '' then
      redis.call('HDEL', ${K.retainedOwners}, ${A.laneKey})
    else
      redis.call('HSET', ${K.retainedOwners}, ${A.laneKey}, ${A.owner})
      redis.call('SADD', incarnation_keys_key, ${K.retainedOwners})
    end
  end
end
-- A channel's local subscriptions awaiting the commit find their fence token ahead of its frame, after a byte no frame
-- starts with.
local fence = string.char(${REDIS_DELIVERY_FENCE_BYTE})
local lane_message = frame
if ${A.channelFence} ~= '' then lane_message = fence .. ${A.channelFence} .. frame end
redis.call('PUBLISH', channel_key, lane_message)
if ${A.laneKind} == 'binary' then
  local fan_in = struct.pack('>I2', #${A.laneKey}) .. ${A.laneKey} .. frame
  local every_track, every_member = fan_in, fan_in
  if ${A.everyTrackFence} ~= '' then every_track = fence .. ${A.everyTrackFence} .. fan_in end
  if ${A.everyMemberFence} ~= '' then every_member = fence .. ${A.everyMemberFence} .. fan_in end
  redis.call('PUBLISH', ${K.everyTrackChannel}, every_track)
  redis.call('PUBLISH', ${K.everyMemberChannel}, every_member)
end
return '{"kind":"accepted","seq":' .. seq_text .. ',"timestamp":' .. ts_text .. '}'
`
}

const COMMIT_LUA = `${ALLOWED_LUA}${HEAD_PRELUDE}
${REDIS_ORDERING_FRAME_LUA}${ORDER_RECORD_LUA}
${commitLua(COMMIT_ALONE)}`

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
// counts at the incarnation's next revision, the members' lane orders, their retained
// binary frames and the semantic frame of each that owns it as the script finds it, the
// track lane sets of the members' binary lanes, then its commit, as COMMIT commits.
//   KEYS: `OPERATION_KEYS`, then the keys the plan gives the index of ARGV:
//   [1]=inc [2]=the plan, an `OperationPacket` as JSON (its type says what
//   each field holds and where its KEYS
//         and ARGV are), then the bytes and COMMIT's ARGV the plan gives the index of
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
} as const
const OPERATION_KEY = luaRefs('KEYS', OPERATION_KEYS)
/** The KEYS and ARGV of the commit an operation carries, as OPERATION's
 *  tables CK and CA hold them. */
const COMMIT_IN_OPERATION_KEY = luaRefs('CK', COMMIT_KEYS)
const COMMIT_IN_OPERATION_ARG = luaRefs('CA', COMMIT_ARGS)
const COMMIT_IN_OPERATION: CommitLayout = {
  K: COMMIT_IN_OPERATION_KEY,
  A: COMMIT_IN_OPERATION_ARG,
  args: 'CA',
  inOperation: true,
}
const OPERATION_HOLD = {
  head: 'string',
  rev: 'string',
  incarnationKeys: 'set',
  cellIndex: 'zset',
  cellValues: 'hash',
  cellVersions: 'hash',
  retainedLanes: 'set',
  semanticRetained: 'string',
  retainedOwners: 'hash',
  cellLapses: 'hash',
} satisfies Record<keyof typeof OPERATION_KEYS, Hold>
const OPERATION_HOLDS = holdList(OPERATION_KEYS, OPERATION_HOLD)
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

const OPERATION_LUA = `${ALLOWED_LUA}${HEAD_PRELUDE}${REDIS_ORDERING_FRAME_LUA}${ORDER_RECORD_LUA}${cellWritesLua(OPERATION_KEY.cellLapses)}${RETAINED_DELETE_FN_LUA}
local function tf_commit(CK, CA)
${commitLua(COMMIT_IN_OPERATION)}
end
${jsonLua('plan', 'ARGV[2]', "'the operation'")}
local rev_key, incarnation_keys_key = ${OPERATION_KEY.rev}, ${OPERATION_KEY.incarnationKeys}
local cell_index_key, retained_lanes_key = ${OPERATION_KEY.cellIndex}, ${OPERATION_KEY.retainedLanes}
local semantic_key, owners_key = ${OPERATION_KEY.semanticRetained}, ${OPERATION_KEY.retainedOwners}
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
local CK, CA = {}, {}
if plan.commit[1] then
  for i = 1, ${Object.keys(COMMIT_KEYS).length} do CK[i] = KEYS[plan.commit[1] + i - 1] end
  for i = plan.commit[2], #ARGV do CA[#CA + 1] = ARGV[i] end
end
tf_cell_writes_allowed()
tf_allowed('INCR', rev_key)
tf_allowed('SADD', incarnation_keys_key, '')
tf_allowed('SREM', incarnation_keys_key, '')
for _, member in ipairs(plan.members) do tf_allowed('UNLINK', KEYS[member[4]]) end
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
for _, cell in ipairs(plan.expiring) do tf_allowed('SET', KEYS[cell[3]], '', 'PX', '1') end
if plan.commit[1] then
${commitAllowedLua(COMMIT_IN_OPERATION, 'operation')}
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
if plan.commit[1] then
  local commit_kind = ${COMMIT_IN_OPERATION_ARG.laneKind}
  local commit_member_lane = commit_kind == 'inbox' or commit_kind == 'binary'
  ${laneOrderLua(COMMIT_IN_OPERATION_KEY.order, 'commit_member_lane', COMMIT_IN_OPERATION_ARG.laneKey, ['commit_base', 'commit_prev', 'commit_had'])}
  ${commitHoldsLua(COMMIT_IN_OPERATION, 'commit_had', 'operation')}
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
if #plan.prefixes > 0 or #plan.mutations > 0 or #plan.counts > 0 then
  redis.call('SADD', incarnation_keys_key, rev_key, cell_index_key, ${OPERATION_KEY.cellValues},
    ${OPERATION_KEY.cellVersions}, ${OPERATION_KEY.cellLapses})
end
for _, member in ipairs(plan.members) do
  redis.call('SREM', incarnation_keys_key, KEYS[member[4]])
  redis.call('UNLINK', KEYS[member[4]])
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
for _, lane in ipairs(plan.trackLanes) do
  redis.call('SREM', KEYS[lane[2]], lane[1])
  if redis.call('SCARD', KEYS[lane[2]]) == 0 then redis.call('SREM', incarnation_keys_key, KEYS[lane[2]]) end
end
for _, cell in ipairs(plan.expiring) do redis.call('SET', KEYS[cell[3]], ARGV[cell[1]], 'PX', cell[2]) end
local commit = 'null'
if plan.commit[1] then commit = tf_commit(CK, CA) end
return {commit, unpack(counters)}
`

// Directory records use three co-slotted global keys. Put and compare-delete are each one
// atomic record, so a delete given the listing it read erases nothing a put wrote since:
// each put writes a listing no put wrote before.
//   KEYS: [1]=index [2]=tags [3]=checks ARGV: [1]=room id [2]=the listing, its tag and
//   version (`directoryListing()` in RedisRoomDriver.ts) [3]=when it is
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

type Invocation = { keys: readonly string[]; argv: ReadonlyArray<string | Buffer> }

/** One script: whether it writes, its KEYS and ARGV for a call, and its reply
 *  decoded. `numberOfKeys` is how many KEYS every call gives, `null` where a call's
 *  own input decides; `binaryReply` reads bulk strings as Buffers; a start read's
 *  `formerLua` is the same read as a Cluster node that lost the key's slot answers
 *  it, from its own data (`startRead`). */
type RedisCommand<Input, Output> = {
  /** The script's name, which tells it from the others where a run is read. */
  readonly name: string
  readonly lua: string
  /** It may write: a failure that Redis doesn't prove came before it ran may have taken effect. */
  readonly writes: boolean
  /** What each of a write script's KEYS holds, by index, as its checks read it. */
  readonly holds?: readonly Hold[]
  readonly numberOfKeys: number | null
  readonly binaryReply?: true
  readonly formerLua?: string
  invoke(prefix: string, input: Input): Invocation
  parse(reply: unknown, input: Input): Output
}

const command = <Input, Output>(spec: RedisCommand<Input, Output>): RedisCommand<Input, Output> => spec

/** A start read's script, and the same read as a Cluster node that lost the key's slot
 *  answers it: from a replica too, and writing nothing. */
const startRead = (lua: string) => ({
  lua: `local tf_former = false\n${lua}`,
  formerLua: `local tf_former = true\n${lua}`,
})

type RoomInc = { roomId: string; inc: string }
type DirectoryPutInput = { roomId: string; listing: string; checkAt: number; minDelayMs: number }

type CommitInput = RoomInc & {
  lane: LaneId
  laneKey: string
  channels: CommitChannels
  payload: Uint8Array
  retain: boolean
  owner: string | undefined
  closingLease: string | undefined
  required: RequiredCells | undefined
  fenceTokens: FenceTokens
  kit: RoomPlaneKit
}

/** The commit script's JSON reply: a required cell that doesn't hold by its index among them. */
type CommitReply =
  | StaleIncarnation
  | { kind: 'stale-cell'; index: number }
  | { kind: 'accepted'; seq: number; timestamp: number }

/** A commit as the driver hands it on: a required cell that doesn't hold by its key. */
type CommitOutcome = StaleCommit | Extract<CommitReply, { kind: 'accepted' }>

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
  /** The dropped members' binary lanes, which leave their tracks' lane sets, their KEY. */
  trackLanes: [lane: string, keys: number][]
  /** Each expiring cell: its bytes' index in ARGV, its TTL, and its KEY. */
  expiring: [argv: number, ttlMs: number, keys: number][]
  /** Where COMMIT's KEYS and ARGV start; empty without a commit. */
  commit: [keys: number, argv: number] | []
}

/** What OPERATION applies: an operation's writes, the version each cell its plan read was
 *  at ('' while absent), each member it drops with the lanes its order hash had and the
 *  binary lanes it retained, and its commit. */
type OperationInput = RoomInc & {
  writes: OperationWrites
  reads: ReadonlyMap<string, string>
  members: readonly { member: string; lanes: readonly string[]; retained: readonly string[] }[]
  commit: CommitInput | null
  kit: RoomPlaneKit
}

type OperationOutcome =
  | StaleIncarnation
  | { kind: 'conflict' }
  | { kind: 'done'; counters: Map<string, CellCounter>; commit: CommitReply | null }

const REDIS_COMMANDS = {
  publish: command({
    name: 'tfPublish',
    writes: true,
    holds: PUBLISH_HOLDS,
    lua: PUBLISH_LUA,
    numberOfKeys: 2,
    invoke: (prefix, { route, payload }: { route: BroadcastRoute; payload: BroadcastPayload }) => {
      const data = publishedData(payload)
      if (typeof data === 'string') assertPublishable(Buffer.byteLength(data))
      else assertPublishable(data.byteLength)
      // ioredis sends a string as UTF-8.
      let sent: string | Buffer
      if (typeof payload === 'string') sent = payload
      else sent = toBuffer(payload)
      return {
        keys: broadcastPublishKeys(prefix, route),
        argv: [sent, route.kind, toBuffer(drawCommitId())],
      }
    },
    parse: (reply) => {
      // The ordering itself is checked by core, as every driver's is.
      const [seq, timestamp] = twoOf(list(reply))
      return { seq: number(seq), timestamp: number(timestamp) }
    },
  }),
  headExchange: command({
    name: 'tfRoomHeadExchange',
    writes: true,
    holds: CELL_HOLDS,
    lua: HEAD_EXCHANGE_LUA,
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
      const keys = [headKey(prefix, roomId)]
      if (counts.length > 0 && inc !== null) {
        keys.push(
          revKey(prefix, roomId, inc),
          incarnationKeysKey(prefix, roomId, inc),
          cellIndexKey(prefix, roomId, inc),
          cellValuesKey(prefix, roomId, inc),
          cellVersionsKey(prefix, roomId, inc),
          cellLapsesKey(prefix, roomId, inc),
        )
      }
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
    name: 'tfRoomReadHead',
    writes: false,
    lua: READ_HEAD_LUA,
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
    name: 'tfRoomReadCells',
    writes: false,
    lua: READ_CELLS_LUA,
    numberOfKeys: 5,
    binaryReply: true,
    invoke: (prefix, { roomId, inc, sel }: RoomInc & { sel: CellSelection }) => {
      let selected: string[]
      if (sel.kind === 'keys') selected = ['keys', ...sel.keys]
      else selected = ['prefix', sel.prefix]
      return {
        keys: [
          headKey(prefix, roomId),
          cellIndexKey(prefix, roomId, inc),
          cellValuesKey(prefix, roomId, inc),
          cellVersionsKey(prefix, roomId, inc),
          cellLapsesKey(prefix, roomId, inc),
        ],
        argv: [inc, ...besideArgv(sel.beside), ...selected],
      }
    },
    parse: (reply): CellsRead => {
      const [tag, now, ...found] = cellsReply(reply)
      if (tag === 'stale-incarnation') return { kind: 'stale-incarnation' }
      assert(now !== undefined, 'Cells read script returned no time')
      return parseCells(now, found, tag.endsWith(':beside'))
    },
  }),
  readExpiringCells: command({
    name: 'tfRoomReadExpiringCells',
    writes: false,
    lua: READ_EXPIRING_CELLS_LUA,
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
    name: 'tfRoomReadCellPage',
    writes: false,
    lua: READ_CELL_PAGE_LUA,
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
        keys: [
          headKey(prefix, roomId),
          cellIndexKey(prefix, roomId, inc),
          cellValuesKey(prefix, roomId, inc),
          cellVersionsKey(prefix, roomId, inc),
          cellLapsesKey(prefix, roomId, inc),
        ],
        argv: [inc, from, cellPrefix, String(pageSize), ...besideArgv(beside)],
      }
    },
    parse: (reply): CellsRead & { after?: string } => {
      const [tag, now, ...found] = cellsReply(reply)
      const [kind, withBeside] = tag.split(':')
      if (kind === 'stale-incarnation') return { kind: 'stale-incarnation' }
      assert(now !== undefined, 'Cells page script returned no time')
      if (kind === 'cells') return parseCells(now, found, withBeside !== undefined)
      const [after, ...cells] = found
      assert(after !== undefined, 'Cells page script returned no last key')
      return { ...parseCells(now, cells, withBeside !== undefined), after: after.toString() }
    },
  }),
  laneStart: command({
    name: 'tfRoomLaneStart',
    writes: false,
    ...startRead(LANE_START_LUA),
    numberOfKeys: 2,
    binaryReply: true,
    invoke: (prefix, { roomId, inc, lane, laneKey }: RoomSubscriptionSource & { laneKey: string }) => {
      if (lane.kind === 'inbox' || lane.kind === 'binary') {
        const memberKey = memberOrderKey(prefix, roomId, inc, lane.member)
        return { keys: [headKey(prefix, roomId), memberKey], argv: [inc, laneKey] }
      }
      return {
        keys: [headKey(prefix, roomId), orderKey(prefix, roomId, inc, laneKey)],
        argv: [inc, ''],
      }
    },
    parse: (reply, { roomId, laneKey }): StartRead<Map<string, LaneStart>> | 'ended' | null => {
      if (reply === null) return null
      if (isEnded(reply)) return 'ended'
      const [authority, record] = twoOf(bytesList(reply))
      const read = new Map<string, LaneStart>()
      if (record.byteLength > 0) read.set('', decodeLaneOrder(record, laneWhere(roomId, laneKey)))
      return { authority: authority.toString(), read }
    },
  }),
  memberLaneStarts: command({
    name: 'tfRoomMemberLaneStarts',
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
    ):
      | StartRead<{
          cursor: string
          starts: Array<[string, LaneStart]>
        }>
      | 'ended'
      | null => {
      if (reply === null) return null
      if (isEnded(reply)) return 'ended'
      const [authority, page] = twoOf(list(reply))
      const [cursor, fields] = twoOf(list(page))
      const starts: Array<[string, LaneStart]> = []
      eachPair(list(fields), 0, (lane, record) => {
        const laneKey = bytes(lane).toString()
        starts.push([laneKey, decodeLaneOrder(bytes(record), laneWhere(roomId, laneKey))])
      })
      return {
        authority: bytes(authority).toString(),
        read: { cursor: bytes(cursor).toString(), starts },
      }
    },
  }),
  trackLanes: command({
    name: 'tfRoomTrackLanes',
    writes: false,
    ...startRead(TRACK_LANES_LUA),
    numberOfKeys: 2,
    invoke: (prefix, { roomId, inc, track, cursor }: RoomInc & { track: string; cursor: string }) => ({
      keys: [headKey(prefix, roomId), trackLanesKey(prefix, roomId, inc, track)],
      argv: [inc, cursor],
    }),
    parse: (reply): StartRead<{ cursor: string; lanes: string[] }> | 'ended' | null => {
      if (reply === null) return null
      if (isEnded(reply)) return 'ended'
      const [authority, page] = twoOf(list(reply))
      const [cursor, lanes] = twoOf(list(page))
      return { authority: text(authority), read: { cursor: text(cursor), lanes: texts(lanes) } }
    },
  }),
  laneMarks: command({
    name: 'tfRoomLaneMarks',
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
      keys: lanes.map((laneKey) => memberOrderKey(prefix, roomId, inc, binaryLaneOf(kit, laneKey).member)),
      argv: lanes,
    }),
    parse: (reply, { roomId, lanes }): StartRead<Array<LaneStart | null>> => {
      const [authority, records] = twoOf(list(reply))
      return {
        authority: bytes(authority).toString(),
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
    name: 'tfBroadcastStart',
    // It sets the key's mark where none is; as a former master's read, it writes nothing.
    writes: true,
    holds: BROADCAST_START_HOLDS,
    ...startRead(BROADCAST_START_LUA),
    numberOfKeys: 1,
    binaryReply: true,
    invoke: (prefix, route: BroadcastRoute) => ({
      keys: [broadcastSequenceKey(prefix, route.key)],
      argv: [],
    }),
    // The lane of a route counts its kind's publishes, in which a hole is a lost message.
    parse: (reply, { key, kind }): StartRead<Map<string, LaneStart>> => {
      const [authority, record] = twoOf(bytesList(reply))
      const read = new Map<string, LaneStart>()
      if (record.byteLength > 0) {
        read.set('', decodeBroadcastOrder(record, kind, `the Broadcast key '${key}'`))
      }
      return { authority: authority.toString(), read }
    },
  }),
  dropPage: command({
    name: 'tfRoomDropPage',
    writes: true,
    holds: DROP_PAGE_HOLDS,
    lua: DROP_PAGE_LUA,
    numberOfKeys: null,
    invoke: (prefix, { roomId, inc, keys }: RoomInc & { keys: readonly string[] }) => ({
      keys: [headKey(prefix, roomId), ...keys],
      argv: [inc],
    }),
    parse: (reply) => reply === 1,
  }),
  dropIncarnation: command({
    name: 'tfRoomDropIncarnation',
    writes: true,
    holds: DROP_INCARNATION_HOLDS,
    lua: DROP_INCARNATION_LUA,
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
    name: 'tfRoomCellsExchange',
    writes: true,
    holds: CELL_HOLDS,
    lua: CELLS_EXCHANGE_LUA,
    numberOfKeys: 7,
    invoke: (prefix, { roomId, inc, exchange }: RoomInc & { exchange: CellsExchange }) => {
      const { counts = [] } = exchange
      return {
        keys: [
          headKey(prefix, roomId),
          revKey(prefix, roomId, inc),
          incarnationKeysKey(prefix, roomId, inc),
          cellIndexKey(prefix, roomId, inc),
          cellValuesKey(prefix, roomId, inc),
          cellVersionsKey(prefix, roomId, inc),
          cellLapsesKey(prefix, roomId, inc),
        ],
        argv: [
          inc,
          String(exchange.mutations.length),
          String(exchange.expect.length),
          String(counts.length),
          ...exchange.mutations.flatMap(({ key, bytes, lapsesInMs }) => {
            if (bytes === null) return [key, 'del', '', '']
            return [key, 'set', toBuffer(bytes), lapseArg(lapsesInMs)]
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
    name: 'tfRoomCommit',
    writes: true,
    holds: COMMIT_HOLDS,
    lua: COMMIT_LUA,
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
    name: 'tfRoomOperation',
    writes: true,
    holds: OPERATION_HOLDS,
    lua: OPERATION_LUA,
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
      const trackLanes = members
        .flatMap(({ lanes }) => lanes.filter((key) => kit.decodeLaneKey(key).kind === 'binary'))
        .map((laneKey): [string, number] => [
          laneKey,
          keysAt(trackLanesKey(prefix, roomId, inc, binaryLaneOf(kit, laneKey).track)),
        ])
      const expiring = writes.expiring.map(({ key, bytes, ttlMs }): [number, number, number] => {
        argv.push(toBuffer(bytes))
        return [argv.length, ttlMs, keysAt(expiringCellKey(prefix, roomId, inc, key))]
      })
      let commitAt: OperationPacket['commit'] = []
      if (commit !== null) {
        const invocation = commitInvocation(prefix, commit)
        commitAt = [keysAt(...invocation.keys), argv.length + 1]
        argv.push(...invocation.argv)
      }
      const packet: OperationPacket = {
        expect: [...reads],
        members: members.map(({ member, lanes, retained }) => [
          member,
          lanes.length,
          retained.length,
          keysAt(memberOrderKey(prefix, roomId, inc, member), retainedOfKey(prefix, roomId, inc, member)),
        ]),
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
      return { keys, argv }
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
      const commit = text(counted[0])
      const counters = countersOf(counted)
      if (commit === 'null') return { kind: 'done', counters, commit: null }
      return { kind: 'done', counters, commit: commitReply(json(commit)) }
    },
  }),
  directoryPut: command({
    name: 'tfRoomDirectoryPut',
    writes: true,
    holds: DIRECTORY_HOLDS,
    lua: DIRECTORY_PUT_LUA,
    numberOfKeys: 3,
    invoke: (prefix, { roomId, listing, checkAt, minDelayMs }: DirectoryPutInput) => {
      let checkAtArg = ''
      if (checkAt !== Infinity) checkAtArg = String(checkAt)
      return {
        keys: [directoryIndexKey(prefix), directoryTagsKey(prefix), directoryChecksKey(prefix)],
        argv: [roomId, listing, checkAtArg, String(minDelayMs)],
      }
    },
    parse: () => {},
  }),
  directoryDelete: command({
    name: 'tfRoomDirectoryDelete',
    writes: true,
    holds: DIRECTORY_HOLDS,
    lua: DIRECTORY_DELETE_LUA,
    numberOfKeys: 3,
    invoke: (prefix, { roomId, listing }: { roomId: string; listing: string }) => ({
      keys: [directoryIndexKey(prefix), directoryTagsKey(prefix), directoryChecksKey(prefix)],
      argv: [roomId, listing],
    }),
    parse: () => {},
  }),
  directoryDue: command({
    name: 'tfRoomDirectoryDue',
    writes: false,
    lua: DIRECTORY_DUE_LUA,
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
  const { kind, index, seq, timestamp } = reply
  if (kind === 'stale-incarnation') return { kind }
  if (kind === 'stale-cell') {
    assert(typeof index === 'number', 'Commit script returned a stale cell with no index')
    return { kind, index }
  }
  assert(
    kind === 'accepted' && typeof seq === 'number' && typeof timestamp === 'number',
    'Commit script returned an unexpected reply',
  )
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

/** A cells read script's reply (`CELLS_REPLY_LUA`): its tag, then its items. */
function cellsReply(reply: unknown): [string, ...Buffer[]] {
  assert(Array.isArray(reply), 'Cells read script returned no array')
  const items: unknown[] = reply
  const buffers = items.filter((item): item is Buffer => Buffer.isBuffer(item))
  assert(buffers.length === items.length, 'Cells read script returned an item that is no bytes')
  const [tag, ...rest] = buffers
  assert(tag !== undefined, 'Cells read script returned no tag')
  return [tag.toString(), ...rest]
}

/** A read's cells, each its key, value, version and whether it lapsed
 *  (`CELLS_REPLY_LUA`); with `withBeside`, each followed by what its reference names. */
function parseCells(now: Buffer, found: Buffer[], withBeside: boolean): Extract<CellsRead, { kind: 'read' }> {
  const cells = new Map<string, Uint8Array>()
  const versions = new Map<string, string>()
  const lapsed = new Set<string>()
  const beside = new Map<string, Uint8Array | null>()
  let stride = 4
  if (withBeside) stride = 6
  assert(found.length % stride === 0, 'Cells read script returned an unexpected reply')
  for (let i = 0; i < found.length; i += stride) {
    const [key, value, version, lapse, named, target] = found.slice(i, i + stride)
    assert(key !== undefined && value !== undefined && version !== undefined && lapse !== undefined)
    const name = key.toString()
    cells.set(name, Uint8Array.from(value))
    versions.set(name, version.toString())
    if (lapse.toString() === '1') lapsed.add(name)
    if (!withBeside) continue
    assert(named !== undefined && target !== undefined)
    const tag = named.toString()
    if (tag === 'cell') beside.set(name, Uint8Array.from(target))
    else if (tag !== 'none') beside.set(name, null)
  }
  const read: Extract<CellsRead, { kind: 'read' }> = {
    kind: 'read',
    cells,
    versions,
    now: Number(now.toString()),
    lapsed,
  }
  if (withBeside) read.beside = beside
  return read
}

/** A cell's lapse as a script's argument: `''` for one that never lapses. */
function lapseArg(lapsesInMs: number | undefined): string {
  if (lapsesInMs === undefined) return ''
  return String(lapsesInMs)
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

/** A start read's reply once the stored head says its incarnation ended:
 *  closed, lapsed or replaced. */
function isEnded(reply: unknown): boolean {
  if (Buffer.isBuffer(reply)) return reply.toString() === 'ended'
  return reply === 'ended'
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
  throw overflowError(bytes)
}

function overflowError(bytes: number): ChannelOverflowError {
  return new ChannelOverflowError(
    `Telefunc's Redis backend takes a message of ${PUBLISH_MAX_BYTES} bytes at most, and this one has ${bytes}`,
  )
}

/** A Room commit's ceiling counts what its publisher published, as a
 *  broadcast's does, and bounds what Room puts beside it, which a sender's
 *  meta can make as large as it is. */
function assertCommittable({ lane, payload, kit }: Pick<CommitInput, 'lane' | 'payload' | 'kit'>): void {
  if (payload.byteLength <= PUBLISH_MAX_BYTES) return
  const published = kit.publishedBytes(lane, payload)
  assertPublishable(published)
  if (payload.byteLength - published <= ROOM_FRAMING_MAX_BYTES) return
  throw new ChannelOverflowError(
    `Telefunc's Redis backend takes a Room message whose track name and metadata take ${ROOM_FRAMING_MAX_BYTES} bytes at most beside its data, and this one's take ${payload.byteLength - published}`,
  )
}

/** COMMIT's KEYS and ARGV, which OPERATION's commit takes too. */
function commitInvocation(
  prefix: string,
  input: CommitInput,
): {
  keys: string[]
  argv: (string | Buffer)[]
} {
  const { roomId, inc, lane, laneKey, channels, fenceTokens } = input
  assertCommittable(input)
  const retained = retainedKey(prefix, roomId, inc, laneKey)
  const indexed = lane.kind === 'binary' && input.retain
  let order: string
  if (lane.kind === 'inbox' || lane.kind === 'binary') {
    order = memberOrderKey(prefix, roomId, inc, lane.member)
  } else {
    order = orderKey(prefix, roomId, inc, laneKey)
  }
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
  keys[COMMIT_KEYS.cellLapses] = cellLapsesKey(prefix, roomId, inc)
  const argv: (string | Buffer)[] = []
  argv[COMMIT_ARGS.inc] = inc
  argv[COMMIT_ARGS.laneKind] = lane.kind
  argv[COMMIT_ARGS.closingLease] = input.closingLease ?? ''
  if (input.retain) argv[COMMIT_ARGS.retain] = '1'
  else argv[COMMIT_ARGS.retain] = '0'
  argv[COMMIT_ARGS.payload] = toBuffer(input.payload)
  argv[COMMIT_ARGS.channelFence] = fenceTokens.lane
  argv[COMMIT_ARGS.everyTrackFence] = fenceTokens.everyTrack
  argv[COMMIT_ARGS.laneKey] = laneKey
  argv[COMMIT_ARGS.everyMemberFence] = fenceTokens.everyMember
  argv[COMMIT_ARGS.owner] = input.owner ?? ''
  const { keys: required = [], beside } = input.required ?? {}
  const [besideFlag, of, reference, target] = besideArgv(beside)
  argv[COMMIT_ARGS.requiredBeside] = besideFlag
  argv[COMMIT_ARGS.requiredOf] = of
  argv[COMMIT_ARGS.requiredReference] = reference
  argv[COMMIT_ARGS.requiredTarget] = target
  argv[COMMIT_ARGS.id] = toBuffer(drawCommitId())
  for (const key of required) argv.push(key)
  return { keys, argv }
}
