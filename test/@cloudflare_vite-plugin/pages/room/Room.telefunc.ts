export {
  onRoomRoundTrip,
  onOrderChannels,
  onSubscribed,
  onJoinRoom,
  onSubscribeThenPublish,
  onListen,
  onPublishFrom,
  onReceived,
  onSetPresence,
  onPresence,
  onFollowEmptied,
  onEmpty,
  onEmptied,
  onListInOrder,
  onCreateRoom,
  onListRooms,
  onRetainLarge,
  onCloseWhenLeft,
  onHoldView,
  onCloseHeld,
  onSubscribeHeld,
  onMetaKeyOrder,
  onThrowingListener,
  onTwoRoutes,
  onJoinClosing,
  onJoinRefused,
  onReplyOutcome,
  onRemovalOutcome,
  onLargeMetaLeaves,
  onJoinOutcome,
  onMetaUpdateOutcome,
  onSendOutcome,
  onBesideRead,
  onSendAfterEnd,
  onSendRefused,
}

import { Broadcast, BroadcastChannel, onBug } from 'telefunc'
import { Room, type RoomOptions } from '@telefunc/room'
import { getRoomPlane, type CellsBeside, type CellsRead } from '@telefunc/room/backend'
import { authorityCalls, authorityClocks, type AuthorityCall } from './authorityCalls'
import { entryOf, present } from '../../../checked'

async function onRoomRoundTrip() {
  const id = `telefunction-${crypto.randomUUID()}`
  const room = await Room.getOrCreate(id)
  const received: unknown[] = []
  room.subscribe((data) => received.push(data))
  const me = await room.join()
  await me.publish('hello')
  const joined = room.count
  await Room.close(id)
  return { joined, received }
}

type Numbered = { from: string; n: number }

/** A Broadcast key and a room each page publishes on, from its own session. */
async function onOrderChannels(id: string) {
  const room = await Room.getOrCreate<Record<string, never>, { name: string }, Numbered>(`order:${id}`)
  Room.allow(room, { join: true, publish: true, meta: true })
  return { channel: new BroadcastChannel<Numbered>({ key: `order:${id}` }), room }
}

/** Runs once what the page subscribed to before the call is in effect. */
async function onSubscribed() {
  return 'subscribed'
}

async function onJoinRoom(id: string) {
  const room = await Room.getOrCreate(`join:${id}`)
  await room.join()
  return 'joined'
}

/** Subscribes, then publishes at once. */
async function onSubscribeThenPublish() {
  const key = `at-once:${crypto.randomUUID()}`
  const received: string[] = []
  Broadcast.subscribe<string>(key, (message) => received.push(message))
  await Broadcast.publish(key, 'at-once')
  for (let i = 0; i < 50 && received.length === 0; i++) await new Promise((resolve) => setTimeout(resolve, 100))
  return received
}

// What each page's own listeners got, and the presence its room
// last showed, by `<id>:<page>`.
const listeners = new Map<string, { got: string[]; presence: unknown[] }>()

/** The page's session listens to a room's messages and presence and to a Broadcast key,
 *  each listener recording under the page's name. */
async function onListen(id: string, page: string) {
  const got: string[] = []
  const heard: { got: string[]; presence: unknown[] } = { got, presence: [] }
  const room = await Room.getOrCreate(`sessions:${id}`)
  listeners.set(`${id}:${page}`, heard)
  room.subscribe((data) => got.push(`room:${data}`))
  room.onPresence((presence) => {
    heard.presence = presence.map(({ state }) => state)
  })
  Broadcast.subscribe<string>(`sessions:${id}`, (message) => got.push(`broadcast:${message}`))
  // Each subscription is live once its session's own publish reaches it.
  await Broadcast.publish(`sessions:${id}`, `ready:${page}`)
  await (await room.join()).publish(`ready:${page}`)
}

async function onPublishFrom(id: string, message: string) {
  const room = present(await Room.get(`sessions:${id}`), 'the room')
  await (await room.join()).publish(message)
  await Broadcast.publish(`sessions:${id}`, message)
}

async function onReceived(id: string, page: string) {
  return entryOf(listeners, `${id}:${page}`).got.filter((message) => !message.includes('ready:'))
}

/** A participant of the page's session shows the page's name as its presence. */
async function onSetPresence(id: string, page: string) {
  const room = present(await Room.get(`sessions:${id}`), 'the room')
  const me = await room.join()
  me.setPresence({ page })
}

/** The presence the page's session's room shows. */
async function onPresence(id: string, page: string) {
  return entryOf(listeners, `${id}:${page}`).presence
}

/** The rooms a session followed until they closed. */
const emptied = new Map<string, 'open' | 'closed'>()

async function onFollowEmptied(id: string) {
  const room = await Room.getOrCreate(`emptied:${id}`, { departureTimeout: 5_000 })
  emptied.set(id, 'open')
  room.onClose(() => emptied.set(id, 'closed'))
}

/** The room's one participant joins and leaves. */
async function onEmpty(id: string) {
  const room = present(await Room.get(`emptied:${id}`), 'the room')
  await (await room.join()).leave()
}

async function onEmptied(id: string) {
  return entryOf(emptied, id)
}

/** Rooms whose ids differ in their last character, listed by prefix. */
async function onListInOrder() {
  const prefix = `list:${crypto.randomUUID()}:`
  // '！' (U+FF01) sorts after '😀' (U+1F600) by UTF-16 code unit, before it by code point.
  const ids = ['b', '😀', 'a', '！', 'B', 'é', 'z'].map((suffix) => prefix + suffix)
  for (const id of ids) await Room.create(id)
  const listed = (await Room.list({ prefix })).map((room) => room.id.slice(prefix.length))
  for (const id of ids) await Room.close(id)
  return listed
}

/** A room the page's session creates, under the regions test's prefix. */
async function onCreateRoom(id: string, page: string) {
  await Room.create(`regions:${id}:${page}`)
  return 'created'
}

async function onListRooms(id: string) {
  return (await Room.list({ prefix: `regions:${id}:` })).map((room) => room.id)
}

/** A member retains a frame larger than a SQLite row; a view that subscribes afterwards gets it. */
async function onRetainLarge() {
  const id = `retain:${crypto.randomUUID()}`
  const room = await Room.create(id)
  const member = await room.join()
  const frame = new Uint8Array(3 * 1024 * 1024).map((_, i) => i % 251)
  await member.publishBinary(frame, { retain: true })
  const late = present(await Room.get(id), 'the room')
  const { promise, resolve } = Promise.withResolvers<Uint8Array>()
  late.subscribeBinary((data) => resolve(data))
  const replayed = await promise
  await Room.close(id)
  return { size: replayed.byteLength, intact: replayed.every((byte, i) => byte === i % 251) }
}

/** A room with a short departureTimeout, whose only member leaves: it closes by itself. */
async function onCloseWhenLeft() {
  const id = `auto-close:${crypto.randomUUID()}`
  const room = await Room.create(id, { departureTimeout: 1000 })
  const { promise: closed, resolve } = Promise.withResolvers<void>()
  room.onClose(() => resolve())
  await (await room.join()).leave()
  await closed
  return { listed: (await Room.list({ prefix: id })).length }
}

let bugs: string[] | null = null
onBug((err) => bugs?.push(err instanceof Error ? err.message : String(err)))

// The views of a room each page holds, by the id the test gave it.
const heldViews = new Map<string, Room>()

/** A view of a new room, which the page subscribes once another session closed the room. */
async function onHoldView(id: string) {
  await Room.create(`held:${id}`)
  heldViews.set(id, present(await Room.get(`held:${id}`), 'the room'))
}

async function onCloseHeld(id: string) {
  await Room.close(`held:${id}`)
}

/** Subscribes the held view, waits for it to close, and returns the bugs reported meanwhile. */
async function onSubscribeHeld(id: string) {
  bugs = []
  const room = entryOf(heldViews, id)
  const { promise, resolve } = Promise.withResolvers<Error | null>()
  room.onClose(resolve)
  room.subscribe(() => {})
  room.subscribeBinary(() => {}, { track: 'cam' })
  await promise
  const reported = bugs
  bugs = null
  return reported
}

async function onMetaKeyOrder() {
  const id = `meta-order:${crypto.randomUUID()}`
  await Room.create(id, { meta: { b: 1, a: 2 } })
  await Room.updateMeta(id, { c: 3, a: 4 })
  const merged = present(await Room.get(id), 'the room').meta
  await Room.setMeta(id, { z: 1, y: 2 })
  const replaced = present(await Room.get(id), 'the room').meta
  await Room.close(id)
  return { merged: Object.entries(merged), replaced: Object.entries(replaced) }
}

/** A server listener that throws, ahead of a healthy one on the same room: both hear every message. */
async function onThrowingListener() {
  const id = `throwing-listener:${crypto.randomUUID()}`
  const room = await Room.getOrCreate(id)
  let thrower = 0
  let healthy = 0
  room.subscribe(() => {
    thrower++
    throw new Error('Test: a listener throws')
  })
  room.subscribe(() => void healthy++)
  const me = await room.join()
  await me.publish('first')
  await me.publish('second')
  for (let i = 0; i < 50 && (thrower < 2 || healthy < 2); i++) await new Promise((resolve) => setTimeout(resolve, 100))
  await Room.close(id)
  return { thrower, healthy }
}

/** What each of two listeners of one handle got of a member's frames m1…m40 on track 't': one listens to her every
 *  track, the other to every member's 't'. */
async function onTwoRoutes() {
  const id = `two-routes:${crypto.randomUUID()}`
  const room = await Room.create(id)
  const alice = await room.join({ meta: { name: 'Alice' } })
  const view = present(await Room.get(id), 'the room')
  const aliceHere = view.getParticipant(alice.id)
  if (aliceHere === null) throw new Error(`${id}'s view has no Alice`)
  const heard: Record<'everyTrack' | 'everyMember', string[]> = { everyTrack: [], everyMember: [] }
  const named = (data: Uint8Array) => `m${data[0]}`
  aliceHere.subscribeBinary((data) => void heard.everyTrack.push(named(data)))
  view.subscribeBinary((data) => void heard.everyMember.push(named(data)), { track: 't' })
  const lists = Object.values(heard)
  const frame = (n: number) => Uint8Array.from([n])
  const sleep = (ms: number) => new Promise((resolve) => setTimeout(resolve, ms))
  // Both subscriptions are live once each heard a frame.
  for (let tries = 0; lists.some((list) => list.length === 0) && tries < 400; tries++) {
    await alice.publishBinary(frame(0), { track: 't' })
    await sleep(25)
  }
  await sleep(200)
  for (const list of lists) list.length = 0
  for (let n = 1; n <= 40; n++) await alice.publishBinary(frame(n), { track: 't' })
  for (let tries = 0; !lists.every((list) => list.includes('m40')) && tries < 400; tries++) await sleep(25)
  // Long enough for a second copy to arrive.
  await sleep(200)
  await Room.close(id)
  return heard
}

/** The name of a room's authority, as `telefuncDurableObjectCall` sees it. */
const authorityOf = (roomId: string) => `__telefunc_room__:${roomId}`

/** A call that takes a member's inbox: the join that takes it in its own write, or one of the session's own. */
function isInboxRegistration(method: string, [, scopes]: unknown[]): boolean {
  return method === 'runJoinWithInbox' || (method === 'take' && JSON.stringify(scopes).includes('inbox:'))
}

/** Holds the next call of room `roomId`'s authority that `matches` where it reached the authority, until `release()`. */
function holdNextCall(roomId: string, matches: AuthorityCall['matches']) {
  const reached = Promise.withResolvers<void>()
  const release = Promise.withResolvers<void>()
  authorityCalls.set(authorityOf(roomId), { matches, kind: 'hold', reached, release: release.promise })
  return { reached: reached.promise, release: () => release.resolve() }
}

const failureOf = (error: unknown) => ({
  message: error instanceof Error ? error.message : String(error),
  cause: error instanceof Error && error.cause instanceof Error ? error.cause.message : null,
})

/** Joins a room that closes while its authority holds the join's inbox registration: what the join gets, and when. */
async function onJoinClosing() {
  const roomId = `join-closing:${crypto.randomUUID()}`
  const room = await Room.create(roomId)
  const registration = holdNextCall(roomId, isInboxRegistration)
  const startedAt = Date.now()
  const joining = room.join().then(
    () => ({ joined: true, failure: null }),
    (error: unknown) => ({ joined: false, failure: failureOf(error) }),
  )
  await registration.reached
  await Room.close(roomId)
  registration.release()
  const outcome = await joining
  return { ...outcome, seconds: Math.round((Date.now() - startedAt) / 100) / 10 }
}

/** Joins a room whose authority refuses the join's write of its inbox, while another participant is in it: what the
 *  join gets, who is left in the room, and the joins the other participant saw up to the next one, which its room's
 *  control lane delivers after any it announced before. */
async function onJoinRefused() {
  const roomId = `join-refused:${crypto.randomUUID()}`
  const room = await Room.create(roomId)
  await room.join({ meta: { name: 'other' } })
  const seen: unknown[] = []
  room.onJoin((member) => void seen.push(member.meta.name))
  const refusal = 'Test: the authority refused the inbox'
  authorityCalls.set(authorityOf(roomId), { matches: isInboxRegistration, kind: 'refuse', refusal })
  const outcome = await room.join({ meta: { name: 'refused' } }).then(
    () => ({ joined: true, failure: null }),
    (error: unknown) => ({ joined: false, failure: failureOf(error) }),
  )
  const next = await room.join({ meta: { name: 'next' } })
  await next.leave()
  const members = present(await Room.get(roomId), 'the room').count
  await Room.close(roomId)
  return { ...outcome, members, seen }
}

// The calls the size tests make, each with one value of `length` characters in a new room. A Durable Object's SQLite
// storage refuses a row over 8 MiB and 34 bytes; the tests find each call's longest value and run it one longer.

/** What `call` told its caller: resolved, or the name of the error it rejected with. */
const outcomeOf = (call: Promise<unknown>) =>
  call.then(
    () => 'resolved',
    (error: unknown) => (error instanceof Error ? error.name : 'not an Error'),
  )

async function inNewRoom<T>(run: (room: Room, id: string) => Promise<T>, options: RoomOptions = {}) {
  const id = `row-limit:${crypto.randomUUID()}`
  const room = await Room.create(id, options)
  try {
    return await run(room, id)
  } finally {
    await Room.close(id)
  }
}

/** What the sender of an acknowledged DM whose answer has `length` characters was told by the time a later small DM to
 *  the same member had its answer. */
async function onReplyOutcome(length: number) {
  return inNewRoom(async (room) => {
    const sender = await room.join()
    const recipient = await room.join()
    recipient.listen((data) => (data === 'large' ? 'v'.repeat(length) : 'small'))
    let told = 'not told'
    void outcomeOf(sender.send(recipient.id, 'large', { ack: true })).then((outcome) => (told = outcome))
    await sender.send(recipient.id, 'small', { ack: true })
    return { told }
  })
}

/** A removal by identity, with a reason of `length` characters, of a visible tab and a hidden one: what it told, and
 *  the visible tabs the store holds after it. */
async function onRemovalOutcome(length: number) {
  return inNewRoom(async (room, id) => {
    await room.join({ identity: 'u1' })
    await room.join({ identity: 'u1', hidden: true })
    const told = await outcomeOf(Room.removeParticipant(id, { identity: 'u1', reason: 'r'.repeat(length) }))
    return { told, visible: (await Room.getParticipants(id)).length }
  })
}

/** A leave with 34 MB of meta, more than one call to a Durable Object carries, and a removal by identity of two tabs, one
 *  with 8.5 MB, more than a row takes: what each told, and the participants the store holds after them. */
async function onLargeMetaLeaves() {
  return inNewRoom(async (room, id) => {
    const leaver = await room.join()
    await room.join({ identity: 'u1' })
    const tab = await room.join({ identity: 'u1' })
    for (let key = 0; key < 36; key++) await leaver.updateMeta({ [key]: 'v'.repeat(950_000) })
    const left = await outcomeOf(leaver.leave())
    for (let key = 0; key < 9; key++) await tab.updateMeta({ [key]: 'v'.repeat(950_000) })
    const removed = await outcomeOf(Room.removeParticipant(id, { identity: 'u1' }))
    return { left, removed, participants: (await Room.getParticipants(id)).length }
  })
}

/** A join with an identity of 1,000 characters and a meta value of `length`: what it told, the participants it left,
 *  and what the next join is told. */
async function onJoinOutcome(length: number) {
  return inNewRoom(async (room, id) => {
    const told = await outcomeOf(room.join({ identity: 'i'.repeat(1000), meta: { m: 'm'.repeat(length) } }))
    const participants = (await Room.getParticipants(id)).length
    return { told, participants, nextJoin: await outcomeOf(room.join({ identity: 'small' })) }
  })
}

/** A `Room.updateMeta()` of a key of 1,000 characters and a value of `length`: what it told, the meta's keys after it,
 *  and what the next update is told. */
async function onMetaUpdateOutcome(length: number) {
  return inNewRoom(async (_room, id) => {
    await Room.setMeta(id, { seed: 's' })
    const told = await outcomeOf(Room.updateMeta(id, { ['k'.repeat(1000)]: 'v'.repeat(length) }))
    const keys = Object.keys(present(await Room.get(id), 'the room').meta)
    return { told, keys, nextUpdate: await outcomeOf(Room.updateMeta(id, { n: '1' })) }
  })
}

/** What a `Room.send()` by id with `length` characters of data told, and the lengths its recipient got: its commit
 *  hands the message on and keeps no row of it. */
async function onSendOutcome(length: number) {
  return inNewRoom(async (room, id) => {
    const recipient = await room.join()
    const received: number[] = []
    recipient.listen((data) => received.push(String(data).length))
    const told = await outcomeOf(Room.send(id, { id: recipient.id }, 'v'.repeat(length)))
    return { told, received }
  })
}

/** Two private messages at once, the first of which the recipient's session refuses to take. */
async function onSendRefused() {
  return inNewRoom(async (room) => {
    const [sender, recipient] = [await room.join(), await room.join()]
    const received: unknown[] = []
    recipient.listen((data) => received.push(data))
    const told = await Promise.all(['refused', 'after'].map((data) => outcomeOf(sender.send(recipient.id, data))))
    for (let i = 0; i < 50 && received.length === 0; i++) await new Promise((resolve) => setTimeout(resolve, 100))
    return { told, received }
  })
}

const BESIDE: CellsBeside = { of: 'tm:', reference: 'tml:', target: 'tl:' }

/** A cell per filler member, each referencing lease `L1`: with the three below, a prefix read takes two pages. */
const FILLERS = Array.from({ length: 1024 }, (_, i) => `tm:f${String(i).padStart(4, '0')}`)

/** `tm:a` references a lease that is there, `tm:b` one that isn't, `tm:c` none; `tx:a` isn't under `of`. */
const BESIDE_CELLS: Record<string, string> = {
  'tm:a': 'A',
  'tml:a': 'L1',
  'tl:L1': 'lease one',
  'tm:b': 'B',
  'tml:b': 'L2',
  'tm:c': 'C',
  'tx:a': 'X',
  ...Object.fromEntries(
    FILLERS.flatMap((key) => [
      [key, 'F'],
      [`tml:${key.slice(3)}`, 'L1'],
    ]),
  ),
}

function besideText(read: CellsRead): Record<string, string | null> | 'none' {
  if (read.kind !== 'read' || read.beside === undefined) return 'none'
  const decoder = new TextDecoder()
  return Object.fromEntries([...read.beside].map(([key, bytes]) => [key, bytes && decoder.decode(bytes)]))
}

/** What the store reads beside a room's cells: by key, on each page of a prefix read, and without `beside`. */
async function onBesideRead() {
  return inNewRoom(async (_room, id) => {
    const { direct } = getRoomPlane()
    const inc = (await direct.reads.readHead(id))?.currentInc
    if (typeof inc !== 'string') throw new Error(`room ${id} has no incarnation`)
    const encoder = new TextEncoder()
    const mutations = Object.entries(BESIDE_CELLS).map(([key, text]) => ({ key, bytes: encoder.encode(text) }))
    const written = (await direct.compareExchangeCells(id, inc, { expect: [], mutations })).kind
    const keys = ['tm:a', 'tm:b', 'tm:c', 'tx:a', 'tm:absent']
    const byKey = besideText(await direct.reads.readCells(id, inc, { keys, beside: BESIDE }))
    const pages: (Record<string, string | null> | 'none')[] = []
    for await (const page of direct.reads.readCellPages(id, inc, 'tm:', BESIDE)) pages.push(besideText(page))
    const read: Record<string, string | null> = Object.assign({}, ...pages)
    const fillers = FILLERS.filter((key) => read[key] === 'lease one').length
    const others = Object.fromEntries(Object.entries(read).filter(([key]) => !FILLERS.includes(key)))
    const plain = besideText(await direct.reads.readCells(id, inc, { keys }))
    return {
      written,
      byKey,
      pages: pages.length > 1,
      without: pages.filter((page) => page === 'none').length,
      fillers,
      others,
      plain,
    }
  })
}

// A message reaches a participant only while its lease hosts it at the commit that delivers it, and a lease hosts until
// a reap ends it. A reap that finds a lease lapsed, 60.5 min after its server last wrote it, gives it a last call of
// half an hour; one that finds that lapsed too ends it (packages/room/src/server/common/liveness.ts).
const PAST_LEASE_MS = 62 * 60_000
const PAST_LAST_CALL_MS = 2 * PAST_LEASE_MS
/** A room whose clock is set ahead doesn't close by its timeouts. */
const NEVER_ENDS = { emptyTimeout: Infinity, departureTimeout: Infinity }

/** A commit to a member's inbox. */
function isInboxCommit(method: string, [target]: unknown[]): boolean {
  if (method !== 'commitLane' || typeof target !== 'object' || target === null || !('lane' in target)) return false
  const { lane } = target
  return typeof lane === 'object' && lane !== null && 'kind' in lane && lane.kind === 'inbox'
}

/** A member's leave. */
function isLeave(method: string, [, request]: unknown[]): boolean {
  if (method !== 'runOperation' || typeof request !== 'object' || request === null) return false
  return 'name' in request && request.name === 'leave'
}

/** A `Room.send()` by identity, then another whose tab's lease a reap ends after its lookup, before its inbox commit,
 *  while the reap's leave of the tab waits: how many tabs each reached. */
async function onSendAfterEnd() {
  return inNewRoom(async (room, id) => {
    await room.join({ identity: 'person' })
    const send = async () => (await Room.send(id, { identity: 'person' }, 'private message')).length
    const before = await send()
    const commit = holdNextCall(id, isInboxCommit)
    const sending = send()
    await commit.reached
    const leave = holdNextCall(id, isLeave)
    const authority = authorityOf(id)
    authorityClocks.set(authority, PAST_LEASE_MS)
    await Room.getParticipants(id)
    authorityClocks.set(authority, PAST_LAST_CALL_MS)
    const ending = Room.getParticipants(id)
    await leave.reached
    // At the real time the tab's inbox is still subscribed, so a commit the authority took would reach it.
    authorityClocks.delete(authority)
    commit.release()
    const after = await sending
    leave.release()
    await ending
    return { before, after }
  }, NEVER_ENDS)
}
