export {
  onCreateRoom,
  onJoinSpeaker,
  onSpeakerPublishes,
  onGetRoom,
  onGetRoomTail,
  onGetOrCreateRoom,
  onGetOrCreateRoomTail,
  onCreateTypedRoom,
  onOpenGuardedRoom,
  onJoinRoomAllowingNothing,
  onOpenAuditedRoom,
  onGetAudit,
  onJoinAsServer,
  onJoinAsServerAllowed,
  onJoinWithEveryKindOfMeta,
  onJoinRoomAsServer,
  onJoinRoomAsServerSelf,
  onJoinAsServerSelf,
  onJoinAsServerSelfPublishing,
  onJoinTailAsServerSelfGreeting,
  onGetRoomWithMember,
  onGetRoomWithSnapshotMember,
  onWatchRoom,
  onWatchRoomAsSelf,
  onGetWatched,
  onWatchRoomPresence,
  onJoinPresenceActors,
  onSetActorPresence,
  onLeavePresenceActors,
  onWatchRoomTrack,
  onGetWatchedTrack,
  onHoldRetainedReads,
  onHeldRetainedReads,
  onReleaseRetainedReads,
  onWatchEveryFrame,
  onGetEveryFrame,
  onIterateMessages,
  onGetIteratedMessages,
  onKeepRoom,
  onCountKeptRoom,
  onCountRoom,
  onJoinHiddenAndHand,
  onReturnDeparted,
  onHiddenSetMeta,
  onJoinUniqueReject,
  onJoinUniqueReplace,
  onOpenGame,
  onHandOverGame,
  onHiddenLeave,
  onHiddenAfterPlayers,
  onGetHiddenAfterPlayers,
  onCloseRoomWithMember,
  onBackgroundErrors,
  onCloseWhileSubscribing,
  onRoomWhileAway,
  onRoomMetaWhileAway,
  onRoomLeaveWhileJoining,
  onRoomOverflow,
  onParticipantOverflow,
  onGetRoomOverflow,
  onRoomBurst,
  onRoomFlood,
  onRoomMetaFlood,
  onRoomTracks,
  onRoomLossyNearBudget,
  onRoomTextCursor,
  onOpenReliableGapRoom,
  onGetWatchedCount,
  onRoomRelease,
  onFailBackend,
  onDropBackendSubscriptions,
  onListParticipantNames,
  onCreateRoomClosingAfter,
  onSeedRoom,
  onSeedChurn,
  onPing,
  onSystemPublish,
  onSystemSend,
  onSystemSendToUser,
  onUpdateRoom,
  onListRooms,
  onKick,
  onKickByIdentity,
  onCloseRoom,
  onCloseAfterSeries,
  onWatchRoomBinary,
  onGetWatchedBinary,
  onPublishBufferAsServer,
  onSendReusingObjects,
  onSendPackageMessage,
  onPublishRightAfterSubscribe,
  onOpenSlowGuardRoom,
  onConcurrentMetaWrites,
  onReplaceMetaInLoop,
  onStopReplacingMeta,
  onReadMetaAcrossWrite,
  onReadSplitMetaAcrossMerge,
  onCreateRoomWithBytes,
  onLargeMemoryJoin,
  onListenAsUser,
  onPublishAsOtherUser,
  onOpenRecordingGuardRoom,
  onGetGuardCalls,
  onOpenSlowJoinRoom,
  onRoomForDeferredJoin,
  onGetSlowJoins,
  onGetSlowJoinRoom,
  onCloseWhenEmpty,
  onCreateRoomWith,
  onCreateRoomForever,
  onCreateRoomHeld,
  onJoinAndLeaveAsServer,
  onIsOpen,
  onListAsListed,
  onListWhileClosing,
  onRecreate,
  onJoinAnswering,
  onJoinClosed,
  onOpenRoomClosedByJoin,
  onThrowingListener,
  onTwoRoutes,
  onPublishLoop,
  onSubscriberDropped,
  onPublishOverRedisLimit,
  onBusyLanes,
  onLanesAfterDrop,
  onLanesBeforeRewind,
  onLanesPastRewind,
  onSaveReply,
  onSeedAndChurn,
  onStopChurn,
  onPublishWhileEstablishing,
  onPublishOnServer,
  onServerPublisherReads,
  onJoinHiddenHeld,
  onWatchAsServer,
  onRenameWatcher,
  onSetWatcherPresence,
  onWatcherLeaves,
}

import { Buffer } from 'node:buffer'
import {
  Abort,
  Broadcast,
  BroadcastChannel,
  config,
  getContext,
  getRawContext,
  isShieldValidationError,
  onBug,
  shield,
} from 'telefunc'
import { createDeferred, handleCallbackBug } from 'telefunc/__internal'
import { Room, type LocalParticipant, type ParticipantMeta } from '@telefunc/room'
import { sendPrivate } from '@telefunc/room/__internal'
import { allowAll } from '../../allow-all'
import { sleep } from '../../sleep'
import { endOf } from '../endOf'
import { redis, whileRedisSubscribersDown } from '../../redis'
import { cleanupState } from '../../cleanup-state'
import { byteAt, entryOf, messageOf, numberOf, present, textOf } from '../../../checked'
import { forgetServerAction, onServerAction } from '../../server-actions'
import { demandNames, type NamedDemand } from './demandNames'
import { publishMine } from './publishMine'
import {
  addBackendFault,
  dropBackendSubscriptions,
  holdCellPages,
  holdRetainedReads,
  type BackendFault,
} from '../../failing-backend'

async function onCreateRoom(roomId: string) {
  return allowAll(await Room.create(roomId, { meta: { topic: 'e2e' } }))
}

/** A room and a member with bytes in their meta, and what the server reads back. */
async function onCreateRoomWithBytes(roomId: string) {
  const room = allowAll(await Room.create(roomId, { meta: { thumbnail: new Uint8Array([1, 2, 3]) } }))
  const member = await room.join({ meta: { avatar: new Uint8Array([4, 5, 6]) } })
  const onServer = { isBytes: [room.meta.thumbnail, member.meta.avatar].map((value) => value instanceof Uint8Array) }
  return { room, memberId: member.id, onServer }
}

async function onLargeMemoryJoin() {
  const roomId = `large-meta:${crypto.randomUUID()}`
  const room = await Room.create(roomId)
  try {
    const large = 'g'.repeat(29 * 1024 * 1024)
    const member = await room.join({ meta: { large } })
    const [listed] = await Room.getParticipants(roomId)
    return { joined: member.id === listed?.id, keptMeta: listed?.meta.large === large }
  } finally {
    await Room.close(roomId)
  }
}

function requestUser(): string {
  try {
    return getContext<{ user: string }>().user
  } catch {
    return 'withheld'
  }
}

const listeners = new Map<string, (publisher: string) => Promise<unknown>>()
const PUBLISH_MARK = Symbol('test-publish-mark')

async function onListenAsUser() {
  const subscriber = requestUser()
  const id = `context:${crypto.randomUUID()}`
  const room = await Room.create(id)
  const alice = await room.join()
  const bob = await room.join()
  const broadcast = new BroadcastChannel<string>({ key: id })
  const roomMessages: string[] = []
  const broadcastMessages: string[][] = []
  const scopedMarks: unknown[][] = []
  const roomReceived = createDeferred<void>()
  const broadcastsReceived = createDeferred<void>()
  room.subscribe(() => {
    roomMessages.push(requestUser())
    roomReceived.resolve()
  })
  alice.listen(async () => {
    await Promise.resolve()
    return requestUser()
  })
  const offText = broadcast.subscribe(() => {
    const raw = getRawContext()
    scopedMarks.push([raw?.[PUBLISH_MARK] ?? null])
    if (raw !== null) raw[PUBLISH_MARK] = scopedMarks.length
  })
  const offTextAgain = broadcast.subscribe(() => {
    scopedMarks.at(-1)?.push(getRawContext()?.[PUBLISH_MARK] ?? null)
  })
  const offStatic = Broadcast.subscribe<string>(id, async () => {
    const before = requestUser()
    await Promise.resolve()
    broadcastMessages.push([before, requestUser()])
    if (broadcastMessages.length === 2) broadcastsReceived.resolve()
  })
  await Promise.all([offText.opened, offTextAgain.opened, offStatic.opened])

  listeners.set(id, async (publisher) => {
    try {
      await bob.publish('room', { lossy: false })
      const dm = await bob.send(alice.id, 'private', { ack: true })
      await Broadcast.publish(id, 'first')
      await Broadcast.publish(id, 'second')
      await Promise.all([roomReceived.promise, broadcastsReceived.promise])
      return {
        subscriber,
        publisher,
        roomMessages,
        dm,
        broadcastMessages,
        scopedMarks,
        publisherMark: getRawContext()?.[PUBLISH_MARK] ?? null,
      }
    } finally {
      offText()
      offTextAgain()
      offStatic()
      await Promise.all([broadcast.close(), Room.close(id)])
    }
  })
  return id
}

async function onPublishAsOtherUser(id: string) {
  const publish = present(listeners.get(id), 'the listening user')
  listeners.delete(id)
  return await publish(requestUser())
}

async function onGetRoom(roomId: string) {
  return allowAll(present(await Room.get(roomId), 'the room'))
}

/** Tail starts at serialization, covering the gap before the client's first subscribe. */
async function onGetRoomTail(roomId: string) {
  return allowAll(present(await Room.get(roomId, { tail: true }), 'the room'))
}

async function onGetOrCreateRoom(roomId: string) {
  return allowAll(await Room.getOrCreate(roomId, { meta: { topic: 'e2e' } }))
}

async function onGetOrCreateRoomTail(roomId: string) {
  return allowAll(await Room.getOrCreate(roomId, { meta: { topic: 'e2e' }, tail: true }))
}

type ChatMsg = { kind: 'chat'; text: string }

async function onCreateTypedRoom(roomId: string) {
  type Member = { name: string; id?: string }
  type Profile = Member & Record<string, unknown>
  const room = await Room.create<{ topic: string }, Profile, ChatMsg, { x: number }>(roomId, {
    meta: { topic: 'typed' },
  })
  allowAll(room)
  const user = { name: 'Guest', id: 'u1' }
  await Room.updateMeta(room, { topic: 'first' })
  await Room.updateMeta(room, { topic: 'second' })
  const roomMetaRefused = await Room.updateMeta(room, { topic: undefined }).then(() => false, isShieldValidationError)
  const guest: LocalParticipant<Member & { score?: number }> = await room.join({ meta: user })
  return { room, guest, roomMetaRefused }
}

/** A ban ends the call. Other refusals leave the room open. */
async function onOpenGuardedRoom(roomId: string) {
  const schema = { message: shield.type.string }
  const room = present(await Room.get(roomId, { schema }), 'the room')
  Room.allow(room, {
    join: (member) => {
      if (member.meta.name === 'Banned') throw Abort(`blocked join of ${member.meta.name}`)
      return true
    },
    publish: (_from, data) => data !== 'forbidden',
    // @ts-expect-error A JavaScript rule may forget to answer.
    send: (_from, _to, data) => {
      if (data !== 'unanswered') return data !== 'forbidden'
    },
    meta: async (from, meta) => {
      if (from.meta === null) return meta.name !== 'Eve'
      return from.meta.status !== 'here' || meta.status !== 'forbidden'
    },
    presence: (_from, presence) => presence.status !== 'forbidden',
  })
  return room
}

/** A room returned without `Room.allow()`, with a participant that server code acts as first. */
async function onJoinRoomAllowingNothing(roomId: string) {
  const room = present(await Room.get(roomId), 'the room')
  const me = await room.join({ meta: { name: 'Viewer' } })
  await me.updateMeta({ status: 'set by the server' })
  await me.publish('from the server')
  return { room, me }
}

/** What an after-hook saw: a join, a publish or a send. */
type AuditEntry =
  | { kind: 'join'; name: unknown; joinedAt: number }
  | { kind: 'publish'; name: unknown; data: unknown; seq: number }
  | { kind: 'send'; name: unknown; to: unknown; seq: number }

const auditLog = new Map<string, AuditEntry[]>()

function audit(roomId: string, entry: AuditEntry) {
  const list = auditLog.get(roomId) ?? []
  list.push(entry)
  auditLog.set(roomId, list)
}

async function onOpenAuditedRoom(roomId: string) {
  const room = present(await Room.get(roomId), 'the room')
  Room.allow(room, {
    join: true,
    publish: true,
    send: true,
    meta: true,
    onAfterJoin: (member, info) => {
      audit(roomId, { kind: 'join', name: member.meta.name, joinedAt: info.joinedAt })
    },
    onAfterPublish: (from, data, info) => {
      audit(roomId, { kind: 'publish', name: from.meta.name, data, seq: info.seq })
    },
    onAfterSend: (from, to, data, info) => {
      audit(roomId, { kind: 'send', name: from.meta.name, to: to.meta.name, seq: info.seq })
    },
  })
  return room
}

async function onGetAudit(roomId: string) {
  return auditLog.get(roomId) ?? []
}

/** `me` alone, whose page listens, answers and leaves. */
async function onJoinAsServer(roomId: string, name: string) {
  return await Room.join(roomId, { meta: { name }, identity: `user:${name}` })
}

/** `me` alone, whose page may act as it. */
async function onJoinAsServerAllowed(roomId: string, name: string) {
  const room = allowAll(present(await Room.get(roomId), 'the room'))
  return await room.join({ meta: { name }, identity: `user:${name}` })
}

/** A server member whose meta holds a value of each kind that freezing alone leaves changeable. */
async function onJoinWithEveryKindOfMeta(roomId: string) {
  const meta = {
    name: 'Kinds',
    tags: new Map([['role', 'host']]),
    seen: new Set(['a']),
    since: new Date(0),
    bytes: new Uint8Array([1, 2]),
    nested: { deep: { n: 1 }, list: [{ n: 1 }] },
  }
  return (await Room.join(roomId, { meta })).id
}

/** The room and `me`, joined in the same call. */
async function onJoinRoomAsServer(roomId: string, name: string) {
  const room = allowAll(present(await Room.get(roomId), 'the room'))
  return { room, me: await room.join({ meta: { name } }) }
}

/** Co-returned `{ room, me }` suppresses `me`'s echo while preserving other-member delivery. */
async function onJoinRoomAsServerSelf(roomId: string, name: string) {
  const room = allowAll(present(await Room.get(roomId), 'the room'))
  const me = await room.join({ meta: { name }, selfDelivery: false })
  return { room, me }
}

/** `me` alone, joined with `selfDelivery: false`. */
async function onJoinAsServerSelf(roomId: string, name: string) {
  const room = allowAll(present(await Room.get(roomId), 'the room'))
  return await room.join({ meta: { name }, selfDelivery: false })
}

/** `onJoinAsServerSelf()`, and `me` publishes (`publishMine()`) right after it is returned, before its page has it. */
async function onJoinAsServerSelfPublishing(roomId: string, name: string) {
  const me = await onJoinAsServerSelf(roomId, name)
  setTimeout(() => void publishMine(me))
  return me
}

/** The room with its tail and `me`, joined with `selfDelivery: false`, which greets the room before it is returned. */
async function onJoinTailAsServerSelfGreeting(roomId: string, name: string) {
  const room = allowAll(present(await Room.get(roomId, { tail: true }), 'the room'))
  const me = await room.join({ meta: { name }, selfDelivery: false })
  await me.publish('greeting')
  return { room, me }
}

async function onGetRoomWithMember(roomId: string, memberId: string) {
  const room = allowAll(present(await Room.get(roomId), 'the room'))
  const member = room.getParticipant(memberId)
  return { room, member }
}

/** The room with one of its participants as `room.snapshot()` lists it. */
async function onGetRoomWithSnapshotMember(roomId: string, memberId: string) {
  const room = allowAll(present(await Room.get(roomId), 'the room'))
  const member = room.snapshot().participants.find((participant) => participant.id === memberId) ?? null
  return { room, member }
}

/** Keep the watched Room referenced so its independent server subscription survives. */
const watched = new Map<string, unknown[]>()
const watchedRooms = new Map<string, unknown>()

async function onWatchRoom(roomId: string) {
  await watchRoom(roomId)
}

/** `onWatchRoom()`, and the watching room joins `me` with `selfDelivery: false`, which publishes before it is returned. */
async function onWatchRoomAsSelf(roomId: string) {
  const room = allowAll(await watchRoom(roomId))
  const me = await room.join({ meta: { name: 'Me' }, selfDelivery: false })
  await me.publish('mine on the server')
  return me
}

async function watchRoom(roomId: string) {
  const room = present(await Room.get(roomId), 'the room')
  const list: unknown[] = []
  watched.set(roomId, list)
  watchedRooms.set(roomId, room)
  room.subscribe((data) => list.push(data))
  return room
}

async function onGetWatched(roomId: string) {
  return watched.get(roomId) ?? []
}

const presenceActors = new Map<string, Map<string, LocalParticipant>>()

/** A server-side view watching a room's presence, kept like `onWatchRoom()`'s:
 *  `onGetWatched('presence:<roomId>')`. */
async function onWatchRoomPresence(roomId: string) {
  const room = present(await Room.get(roomId), 'the room')
  const key = `presence:${roomId}`
  watchedRooms.set(key, room)
  room.onPresence((list) => {
    watched.set(
      key,
      list.map(({ participant, state }) => [String(participant.meta.name), state]),
    )
  })
}

/** Joins named server-side participants (outside any browser tab's
 *  page) and returns their ids. */
async function onJoinPresenceActors(roomId: string, names: string[]) {
  const room = present(await Room.get(roomId), 'the room')
  const map = new Map<string, LocalParticipant>()
  presenceActors.set(roomId, map)
  const ids: Record<string, string> = {}
  for (const name of names) {
    const member = await room.join({ meta: { name } })
    map.set(name, member)
    ids[name] = member.id
  }
  return ids
}

async function onSetActorPresence(roomId: string, updates: Array<[string, Record<string, unknown> | null]>) {
  const actors = presenceActors.get(roomId)
  for (const [name, state] of updates) actors?.get(name)?.setPresence(state)
}

async function onLeavePresenceActors(roomId: string) {
  const actors = presenceActors.get(roomId)
  presenceActors.delete(roomId)
  for (const actor of actors?.values() ?? []) await actor.leave()
}

const watchedTracks = new Map<string, { frames: number[]; lossy: number[] }>()

/** A server-side view's subscribers, text, one binary track and the lossy track `cursor`, kept like `onWatchRoom()`'s. */
async function onWatchRoomTrack(roomId: string, track: string) {
  const room = present(await Room.get(roomId), 'the room')
  const list: unknown[] = []
  const frames: number[] = []
  const lossy: number[] = []
  watched.set(roomId, list)
  watchedTracks.set(roomId, { frames, lossy })
  watchedRooms.set(roomId, room)
  room.subscribe((data) => list.push(data))
  room.subscribeBinary((data) => frames.push(byteAt(data)), { track })
  room.subscribeBinary((data) => lossy.push(byteAt(data)), { track: 'cursor' })
}

async function onGetWatchedTrack(roomId: string) {
  return { text: watched.get(roomId) ?? [], ...(watchedTracks.get(roomId) ?? { frames: [], lossy: [] }) }
}

const retainedReads = new Map<string, ReturnType<typeof holdRetainedReads>>()

/** The store's reads of the room's retained frames wait until `onReleaseRetainedReads()`. */
async function onHoldRetainedReads(roomId: string) {
  retainedReads.set(roomId, holdRetainedReads(roomId))
}

async function onHeldRetainedReads(roomId: string) {
  return entryOf(retainedReads, roomId).held()
}

async function onReleaseRetainedReads(roomId: string) {
  entryOf(retainedReads, roomId).release()
  retainedReads.delete(roomId)
}

const everyFrame = new Map<string, Array<[number, unknown]>>()

/** A server-side view's subscriber of every member's every track: each frame's first byte and its sender's name. */
async function onWatchEveryFrame(roomId: string) {
  const room = present(await Room.get(roomId), 'the room')
  const frames: Array<[number, unknown]> = []
  everyFrame.set(roomId, frames)
  watchedRooms.set(roomId, room)
  room.subscribeBinary((data, { from }) => frames.push([byteAt(data), from.meta.name ?? null]))
}

async function onGetEveryFrame(roomId: string) {
  return everyFrame.get(roomId) ?? []
}

const iterated = new Map<string, string[]>()

/** A server's `for await` loop over the room's messages: each message's type, sender and data. */
async function onIterateMessages(roomId: string) {
  const room = present(await Room.get<{}, { name: string }, string>(roomId), 'the room')
  const received: string[] = []
  iterated.set(roomId, received)
  void iterateMessages(room, received)
}

async function iterateMessages(room: Room<{}, { name: string }, string>, received: string[]) {
  for await (const message of room.messages())
    received.push(`${message.type} ${message.info.from?.meta.name}: ${message.data}`)
}

async function onGetIteratedMessages(roomId: string) {
  return iterated.get(roomId) ?? []
}

/** Handles kept across calls, on rooms no page holds, so nothing follows them. */
const keptRooms = new Map<string, Room>()

async function onKeepRoom(roomId: string) {
  await Room.create(roomId)
  keptRooms.set(roomId, present(await Room.get(roomId), 'the room'))
}

async function onCountKeptRoom(roomId: string) {
  return entryOf(keptRooms, roomId).count
}

async function onCountRoom(roomId: string) {
  return present(await Room.get(roomId), 'the room').count
}

const hiddenBots = new Map<string, LocalParticipant>()

/** A hidden member, handed to this call's page only. */
async function onJoinHiddenAndHand(roomId: string) {
  const room = allowAll(present(await Room.get(roomId), 'the room'))
  const bot = await room.join({ hidden: true, meta: { name: 'Bot' } })
  hiddenBots.set(roomId, bot)
  return { room, member: room.getParticipant(bot.id) }
}

/** Members read, then gone before the response: one held across an await, one from an older snapshot, and a hidden one
 *  handed to the page. */
async function onReturnDeparted(roomId: string) {
  const room = allowAll(present(await Room.get(roomId), 'the room'))
  const held = await room.join({ meta: { name: 'Held' } })
  const old = await room.join({ meta: { name: 'Old' } })
  const hidden = await room.join({ hidden: true, meta: { name: 'Hidden' } })
  const before = room.snapshot()
  const members = [
    room.getParticipant(held.id),
    before.participants.find(({ id }) => id === old.id),
    room.getParticipant(hidden.id),
  ]
  await Promise.all([held.leave(), old.leave(), hidden.leave()])
  return { room, members }
}

/** Two joins at once with one identity that only one can have, then one more, and one after the first left. */
async function onJoinUniqueReject(roomId: string) {
  const rooms = await Promise.all([Room.getOrCreate(roomId), Room.getOrCreate(roomId)])
  const options = { identity: 'host', hidden: true, unique: 'reject' } as const
  const atOnce = await Promise.all(rooms.map((room) => room.join(options)))
  const [host, ...others] = atOnce.filter((each) => each !== null)
  const listed = rooms.map((room) => room.getParticipants({ hidden: true }).map(({ id }) => id === host?.id))
  const beside = await Room.join(roomId, options)
  await host?.leave()
  const after = await Room.join(roomId, options)
  return { others: others.length, listed, beside, isFreeAgain: after !== null }
}

/** Two joins at once with one identity that the newest has, beside one that has it already. */
async function onJoinUniqueReplace(roomId: string) {
  const options = { identity: 'ann', unique: 'replace' } as const
  const told: string[] = []
  const room = present(await Room.get(roomId), 'the room')
  room.onJoin(() => told.push('join'))
  room.onLeave(() => told.push('leave'))
  room.onEmpty(() => told.push('empty'))
  const tabs = [await Room.join(roomId, options)]
  tabs.push(...(await Promise.all([Room.join(roomId, options), Room.join(roomId, options)])))
  const causes: string[] = []
  for (const tab of tabs) tab.onLeave((err) => causes.push(endOf(err)))
  const listed = await Room.getParticipants(roomId, { identity: 'ann' })
  return { listed: listed.length, isATab: tabs.some(({ id }) => id === listed[0]?.id), causes, told }
}

type Score = { score?: number }
type Game = { runs: number; cleanups: number; hosts: LocalParticipant<Score>[] }
const games = new Map<string, Game>()

/** Scores the moves it gets, with a bot beside it; the third run fails as it starts. */
async function runGame(room: Room, host: LocalParticipant<Score>) {
  const game = entryOf(games, room.id)
  const run = ++game.runs
  if (run === 3) throw new Error('game-bug: a run that fails')
  game.hosts.push(host)
  await room.join({ identity: `bot-${run}` })
  host.listen(async () => {
    const score = (host.meta.score ?? 0) + 1
    await host.setMeta({ score })
    return { run, score }
  })
  return () => void game.cleanups++
}

/** The room and its host, as two page loads at once get them. */
async function onOpenGame(roomId: string) {
  if (!games.has(roomId)) games.set(roomId, { runs: 0, cleanups: 0, hosts: [] })
  const [room, other] = await Promise.all([Room.getOrCreate(roomId), Room.getOrCreate(roomId)])
  const [host, same] = await Promise.all([Room.host(room, runGame), Room.host(other, runGame)])
  Room.allow(room, { join: true, send: (_from, to) => to.id === host.id })
  return { room, host, isSame: host.id === same.id }
}

/** The host leaves, and what the room is then. */
async function onHandOverGame(roomId: string) {
  const game = entryOf(games, roomId)
  const former = game.hosts.at(-1)
  await former?.leave()
  const refused = await former?.setMeta({ score: 0 }).then(
    () => false,
    () => true,
  )
  const bots = (await Room.getParticipants(roomId)).filter(({ identity }) => identity !== null)
  return { runs: game.runs, cleanups: game.cleanups, refused, bots: bots.length }
}

async function onHiddenSetMeta(roomId: string, name: string) {
  await entryOf(hiddenBots, roomId).setMeta({ name })
}

async function onHiddenLeave(roomId: string) {
  await entryOf(hiddenBots, roomId).leave()
}

const hiddenAfterPlayers = new Map<string, { cause: string | null; closed: boolean; refs: unknown[] }>()

/** A hidden member stays after the room's only player left; nothing else holds the room. */
async function onHiddenAfterPlayers(roomId: string) {
  const room = await Room.create(roomId, { departureTimeout: 500 })
  const bot = await room.join({ hidden: true, meta: { name: 'Bot' } })
  const state: { cause: string | null; closed: boolean; refs: unknown[] } = {
    cause: null,
    closed: false,
    refs: [room, bot],
  }
  hiddenAfterPlayers.set(roomId, state)
  bot.onLeave((err) => (state.cause = endOf(err)))
  room.onClose(() => (state.closed = true))
  const player = await room.join({ meta: { name: 'P' } })
  await player.leave()
}

async function onGetHiddenAfterPlayers(roomId: string) {
  const state = entryOf(hiddenAfterPlayers, roomId)
  return { cause: state.cause, closed: state.closed }
}

/** Returns a room closed under its member, as a page gets one that closed while the call ran. */
async function onCloseRoomWithMember(roomId: string) {
  const room = allowAll(await Room.create(roomId))
  const member = room.getParticipant((await room.join({ meta: { name: 'Gone' } })).id)
  const { promise: closed, resolve } = Promise.withResolvers<Error | null>()
  room.onClose(resolve)
  await Room.close(roomId)
  await closed
  return { room, member }
}

let bugs: string[] | null = null
onBug((err) => bugs?.push(err instanceof Error ? err.message : String(err)))

/** Listeners that fail in the background, and un-awaited writes of members a closed room let go. */
async function onBackgroundErrors(roomId: string) {
  bugs = []
  const unhandled: unknown[] = []
  const onUnhandled = (reason: unknown) => void unhandled.push(reason)
  process.on('unhandledRejection', onUnhandled)
  const room = await Room.create<{ score: number }>(roomId, { meta: { score: 0 } })
  void Room.setMeta(room, { score: NaN })
  void Room.updateMeta(room, { score: NaN })
  room.onJoin(async () => {
    throw new Error('room-listener-bug: async onJoin')
  })
  const left = await room.join()
  await left.leave()
  const member = await room.join()
  const { promise: escaped, resolve } = Promise.withResolvers<void>()
  member.listen(async (data) => {
    if (data !== 'escape') throw new Error('room-listener-bug: async listen')
    resolve()
    const error = await left.publish('after-leave').then(
      () => new Error('published after leave'),
      (err: Error) => err,
    )
    error.message = `room-listener-bug: ${error.message}`
    // On Cloudflare, a stack keeps the message its error was made with.
    error.stack = String(error)
    throw error
  })
  const sender = await room.join()
  await sender.send(member.id, 'reject')
  await sender.send(member.id, 'escape')
  await escaped

  const authority = await room.join({ hidden: true })
  await Room.close(roomId)
  authority.publish('after-close')
  authority.publishBinary(new Uint8Array([1]))
  authority.send(member.id, 'after-close')
  authority.setMeta({ name: 'after-close' })
  authority.updateMeta({ name: 'after-close' })
  const awaited = await authority.publish('after-close').then(
    () => null,
    (err: Error) => err.message,
  )
  // Node emits 'unhandledRejection' once the microtask queue drains, before the next macrotask.
  await new Promise(setImmediate)
  process.off('unhandledRejection', onUnhandled)
  const reported = bugs.sort()
  bugs = null
  return { reported, unhandled: unhandled.length, awaited }
}

/** Rooms closed while a view of each subscribes, and the bugs reported meanwhile. */
async function onCloseWhileSubscribing() {
  bugs = []
  const prefix = `e2e-close-while-subscribing:${crypto.randomUUID()}:`
  const closed = await Promise.all(
    Array.from({ length: 10 }, async (_, i) => {
      await Room.create(prefix + i)
      const room = present(await Room.get(prefix + i), 'the room')
      const { promise, resolve } = Promise.withResolvers<Error | null>()
      room.onClose(resolve)
      room.subscribe(() => {})
      room.subscribeBinary(() => {}, { track: 'cam' })
      await Room.close(prefix + i)
      await promise
    }),
  )
  const reported = bugs
  bugs = null
  return { closed: closed.length, reported }
}

const awayMembers = new Map<string, LocalParticipant[]>()

/** What the room does while the page is away, run by the test with `runServerAction()`. */
async function onRoomWhileAway(roomId: string, memberId: string) {
  const room = present(await Room.get(roomId), 'the room')
  const srv = await room.join({ meta: { name: 'Srv' } })
  const gone = await room.join({ meta: { name: 'Gone' } })
  awayMembers.set(roomId, [srv, gone])
  onServerAction(`roomAway_${roomId}`, async () => {
    for (const text of ['m1', 'm2', 'm3']) await srv.publish(text)
    await gone.leave()
    await Room.setMeta(roomId, { topic: 'while-away' })
    await Room.removeParticipant(roomId, { id: memberId, reason: 'while-away' })
    await Room.close(roomId)
    cleanupState[`roomAway_${roomId}`] = 'done'
  })
}

/** Run by the test with `runServerAction()` while the page is away, once per absence: the room's meta changes, then a
 *  member's meta changes. */
async function onRoomMetaWhileAway(roomId: string) {
  const key = `roomMetaAway_${roomId}`
  const room = present(await Room.get(roomId), 'the room')
  const srv = await room.join({ meta: { name: 'Srv' } })
  awayMembers.set(roomId, [srv])
  let absence = 0
  onServerAction(
    key,
    async () => {
      absence++
      await Room.setMeta(roomId, { topic: `away-${absence}` })
      for (let n = 0; n < 6; n++) await srv.setMeta({ name: 'Srv', filler: `${absence}`.padEnd(128 * 1024) })
      cleanupState[key] = `done-${absence}`
    },
    { once: false },
  )
  room.onClose(() => forgetServerAction(key))
}

/** A member the test removes, with `runServerAction()`, while the page is away. */
async function onRoomLeaveWhileJoining(roomId: string) {
  const other = await present(await Room.get(roomId), 'the room').join({ meta: { name: 'Other' } })
  awayMembers.set(roomId, [other])
  onServerAction(`roomLeaveWhileJoining_${roomId}`, async () => {
    await Room.removeParticipant(roomId, { id: other.id, reason: 'while-joining' })
    cleanupState[`roomLeaveWhileJoining_${roomId}`] = 'done'
  })
}

const overflows = new Map<string, { leaves: string[]; refs: unknown[] }>()

/** A speaker says 'before', then, run by the test while the page is offline, 2 MiB: more than its lane's `maxMemory` lets
 *  the server hold. */
async function onRoomOverflow(roomId: string) {
  const room = present(await Room.get(roomId), 'the room')
  const speaker = await room.join({ meta: { name: 'Speaker' } })
  const leaves: string[] = []
  room.onLeave((member, err) => leaves.push(`${member.meta.name}:${endOf(err)}`))
  overflows.set(roomId, { leaves, refs: [room, speaker] })
  onServerAction(`roomOverflow_${roomId}`, async () => {
    for (let n = 0; n < 16; n++) await speaker.publish(String(n).padEnd(128 * 1024))
    cleanupState[`roomOverflow_${roomId}`] = 'done'
  })
  await speaker.publish('before')
}

/** A sender DMs 'before' to the page's server-joined participant `memberId`, then, run by the test while the page is
 *  offline, 2 MiB: more than its lane's `maxMemory` lets the server hold. */
async function onParticipantOverflow(roomId: string, memberId: string) {
  const sender = await present(await Room.get(roomId), 'the room').join({ meta: { name: 'Sender' } })
  awayMembers.set(roomId, [sender])
  onServerAction(`participantOverflow_${roomId}`, async () => {
    // Sent at once: the DMs after the one that closes its channel reach the participant before it leaves.
    await Promise.all(
      Array.from({ length: 16 }, (_, n) => sender.send(memberId, String(n).padEnd(128 * 1024)).catch(() => {})),
    )
    cleanupState[`participantOverflow_${roomId}`] = 'done'
  })
  await sender.send(memberId, 'before')
}

async function onGetRoomOverflow(roomId: string) {
  return entryOf(overflows, roomId).leaves
}

/** A speaker publishes `count` numbered messages of `size` bytes in one go, faster than a wire takes them. */
async function onRoomFlood(roomId: string, count: number, size: number) {
  const speaker = await present(await Room.get(roomId), 'the room').join({ meta: { name: 'Speaker' } })
  awayMembers.set(roomId, [speaker])
  await Promise.all(Array.from({ length: count }, (_, n) => speaker.publish(String(n).padEnd(size))))
}

/** 16 members each set a 256 KiB meta at once: more events than the page's wire takes, and than its lane's `maxMemory`
 *  holds. */
async function onRoomMetaFlood(roomId: string) {
  const room = present(await Room.get(roomId), 'the room')
  const members = await Promise.all(Array.from({ length: 16 }, (_, n) => room.join({ meta: { name: `M${n}` } })))
  awayMembers.set(roomId, members)
  await Promise.all(members.map((member, n) => member.setMeta({ name: `M${n}`, filler: ''.padEnd(256 * 1024) })))
}

/** A speaker says 'before', then, run by the test while the page is offline, sends 8 lossy `pointer` frames of 256 KiB
 *  and goes quiet on that track, then 16 rounds of a lossy `cursor` frame, a reliable `drawing` frame, and a message. The `heavy` track's frames are 256 KiB each, 4 MiB in all: twice what its
 *  lane's `maxMemory` lets the server hold. */
async function onRoomTracks(roomId: string, heavy: 'cursor' | 'drawing') {
  const room = present(await Room.get(roomId), 'the room')
  const speaker = await room.join({ meta: { name: 'Speaker' } })
  awayMembers.set(roomId, [speaker])
  const frame = (track: string) => new Uint8Array(track === heavy ? 256 * 1024 : 1024)
  onServerAction(`roomTracks_${roomId}`, async () => {
    for (let n = 0; n < 8; n++)
      await speaker.publishBinary(new Uint8Array(256 * 1024), { track: 'pointer', meta: { n }, lossy: true })
    for (let n = 0; n < 16; n++) {
      await speaker.publishBinary(frame('cursor'), { track: 'cursor', meta: { n }, lossy: true })
      await speaker.publishBinary(frame('drawing'), { track: 'drawing', meta: { n } })
      await speaker.publish(String(n))
    }
    cleanupState[`roomTracks_${roomId}`] = 'done'
  })
  await speaker.publish('before')
}

/** A room whose `publish` rule holds the publish `'held'` until a speaker sent, run by the test while the page is offline, 14
 *  reliable messages of 132 KiB: past 7/8 of the lane's 2 MiB, so the server frees what it holds for the page, and
 *  within it. */
async function onOpenReliableGapRoom(roomId: string) {
  const room = present(await Room.get(roomId), 'the room')
  const released = createDeferred()
  Room.allow(room, {
    join: true,
    meta: true,
    publish: async (_from, data) => {
      if (data === 'held') await released.promise
      return true
    },
  })
  const speaker = await room.join({ meta: { name: 'Speaker' } })
  awayMembers.set(roomId, [speaker])
  onServerAction(`roomReliableGap_${roomId}`, async () => {
    const padding = 'x'.repeat(132 * 1024)
    for (let n = 0; n < 14; n++) await speaker.publish(`${n} ${padding}`)
    cleanupState[`roomReliableGap_${roomId}`] = 'done'
    released.resolve()
  })
  return room
}

/** A speaker sends, run by the test while the page is offline, 16 positions of 256 KiB on a lossy text track: 4 MiB.
 *  Halfway, a publish on the track without `lossy`, whose outcome the test reads. */
async function onRoomTextCursor(roomId: string) {
  const room = present(await Room.get(roomId), 'the room')
  const speaker = await room.join({ meta: { name: 'Speaker' } })
  awayMembers.set(roomId, [speaker])
  onServerAction(`roomTextCursor_${roomId}`, async () => {
    const padding = ' '.repeat(256 * 1024)
    for (let n = 0; n < 16; n++) {
      if (n === 8) cleanupState[`roomTextCursorPlain_${roomId}`] = await publishPlain(speaker, { n: 'plain' })
      await speaker.publish({ n, padding }, { track: 'cursor', lossy: true })
    }
    cleanupState[`roomTextCursor_${roomId}`] = 'done'
  })
  await speaker.publish({ n: -1 }, { track: 'cursor', lossy: true })
}

/** A publish on the `cursor` track without `lossy`: 'published', or the error it threw. */
async function publishPlain(speaker: LocalParticipant, message: unknown): Promise<string> {
  try {
    await speaker.publish(message, { track: 'cursor' })
    return 'published'
  } catch (err) {
    return messageOf(err)
  }
}

/** A speaker sends, run by the test while the page is offline, 400 KiB to the page's second room, then one lossy 500 KiB
 *  frame on each of three tracks: past 7/8 of its lane's 2 MiB, so the server frees what it holds for the page, and
 *  within it, so it lets go of the second room and needn't let go of the first. */
async function onRoomLossyNearBudget(roomId: string, backlogRoomId: string) {
  const speaker = await present(await Room.get(roomId), 'the room').join({ meta: { name: 'Speaker' } })
  const backlogSpeaker = await present(await Room.get(backlogRoomId), 'the room').join({ meta: { name: 'Speaker' } })
  awayMembers.set(roomId, [speaker, backlogSpeaker])
  onServerAction(`roomLossyNearBudget_${roomId}`, async () => {
    await backlogSpeaker.publish('x'.repeat(400 * 1024))
    for (const track of ['a', 'b', 'c']) {
      await speaker.publishBinary(new Uint8Array(500 * 1024), { track, lossy: true })
    }
    cleanupState[`roomLossyNearBudget_${roomId}`] = 'done'
  })
  await speaker.publish('before')
}

/** A server member publishes `count` messages of `size` bytes, each awaited. */
async function onRoomBurst(roomId: string, count: number, size: number) {
  const room = present(await Room.get(roomId), 'the room')
  const speaker = await room.join({ meta: { name: 'Speaker' } })
  for (let n = 0; n < count; n++) await speaker.publish(String(n).padEnd(size))
  await speaker.leave()
}

async function onGetWatchedCount(roomId: string) {
  return watched.get(roomId)?.length ?? 0
}

const releaseKeepers = new Map<string, LocalParticipant>()

/**
 * Server action roomRelease_<roomId> sets cleanupState roomRelease_<roomId> to what the server still holds.
 * It stays after it runs, so the test can run it after each GC round: it holds only weak references. Once all is
 * released, it goes, and so does the keeper: a leave the backend refuses is reported to `onBug()`.
 */
async function onRoomRelease(roomId: string) {
  const key = `roomRelease_${roomId}`
  const refs = await releaseRefs(roomId)
  onServerAction(
    key,
    async () => {
      const held = Object.entries(refs).map(([name, ref]) => `${name}:${ref.deref() ? 'held' : 'released'}`)
      cleanupState[key] = held.join()
      if (Object.values(refs).some((ref) => ref.deref() !== undefined)) return
      forgetServerAction(key)
      const keeper = present(releaseKeepers.get(roomId), 'the keeper')
      releaseKeepers.delete(roomId)
      await keeper.leave().catch(handleCallbackBug)
    },
    { once: false },
  )
}

// Apart from onRoomRelease: a closure made there would share the scope that holds them.
async function releaseRefs(roomId: string) {
  const room = await Room.create(roomId)
  // Keeps the room open, so what is let go is let go of an open room.
  releaseKeepers.set(roomId, await room.join({ meta: { name: 'Keeper' } }))

  const left = await room.join({ meta: { name: 'Left' } })
  left.listen(() => {})
  left.onLeave(() => {})
  left.onChange(() => {})
  const view = present(await Room.get(roomId), 'the room')
  const departed = present(view.getParticipant(left.id), 'the member that leaves')
  departed.onChange(() => {})
  await left.leave()
  // Listeners added to a member that left, then the view's own, all gone.
  departed.subscribe(() => {})
  departed.subscribeBinary(() => {})
  departed.onChange(() => {})
  const offs = [view.subscribe(() => {}), view.subscribeBinary(() => {}), view.onJoin(() => {}), view.onLeave(() => {})]
  for (const off of offs) off()

  const closedId = `${roomId}:closed`
  const closed = await Room.create(closedId)
  closed.subscribe(() => {})
  closed.onJoin(() => {})
  const member = await closed.join()
  member.listen(() => {})
  await Room.close(closedId)

  return { view: new WeakRef(view), left: new WeakRef(left), closed: new WeakRef(closed), member: new WeakRef(member) }
}

/** The store fails what `fault` names (failing-backend.ts). */
async function onFailBackend(fault: BackendFault) {
  addBackendFault(fault)
}

async function onDropBackendSubscriptions(roomId: string) {
  return dropBackendSubscriptions({ roomId })
}

async function onListParticipantNames(roomId: string) {
  const room = present(await Room.get(roomId), 'the room')
  return room
    .getParticipants()
    .map((member) => member.meta.name)
    .sort()
}

/** A room that closes `emptyTimeout` ms after nothing holds it, if nobody joined it. */
async function onCreateRoomClosingAfter(roomId: string, emptyTimeout: number) {
  await Room.create(roomId, { emptyTimeout })
}

const seeded = new Map<string, LocalParticipant[]>()

/** `count` server members join a new room, a thousand at a time. */
async function onSeedRoom(roomId: string, count: number) {
  const room = await Room.create(roomId)
  const members: LocalParticipant[] = []
  seeded.set(roomId, members)
  while (members.length < count) {
    const batch = Math.min(1_000, count - members.length)
    const base = members.length
    members.push(
      ...(await Promise.all(Array.from({ length: batch }, (_, i) => room.join({ meta: { name: `m${base + i}` } })))),
    )
  }
}

/** One member joins and the first seeded one leaves. */
async function onSeedChurn(roomId: string) {
  const members = entryOf(seeded, roomId)
  members.push(await present(await Room.get(roomId), 'the room').join({ meta: { name: 'late' } }))
  await present(members[0], 'the first seeded member').leave()
}

/** Each room's speaker, joined on the server: the member whose publishes a page subscribes to. */
const speakers = new Map<string, LocalParticipant>()

async function onJoinSpeaker(roomId: string) {
  const speaker = await Room.join(roomId, { meta: { name: 'S' } })
  speakers.set(roomId, speaker)
  return speaker.id
}

/** The speaker publishes `text` as a message or as bytes, on the track `t` or on none, retained or not. */
async function onSpeakerPublishes(
  roomId: string,
  text: string,
  { binary, track, retain = false }: { binary: boolean; track: boolean; retain?: boolean },
) {
  const speaker = speakers.get(roomId)
  if (!speaker) throw new Error(`No speaker joined room ${roomId}`)
  const options = { retain, ...(track && { track: 't' }) }
  if (binary) await speaker.publishBinary(new TextEncoder().encode(text), options)
  else await speaker.publish(text, options)
}

async function onPing() {
  return 'pong'
}

async function onSystemPublish(roomId: string, data: unknown) {
  await Room.publish(roomId, data)
}

async function onSystemSend(roomId: string, participantId: string, data: unknown) {
  return await Room.send(roomId, { id: participantId }, data)
}

async function onSystemSendToUser(roomId: string, identity: string, data: unknown) {
  return await Room.send(roomId, { identity }, data)
}

async function onUpdateRoom(roomId: string, meta: Record<string, unknown>) {
  await Room.setMeta(roomId, meta)
}

async function onListRooms(prefix: string) {
  return (await Room.list({ prefix })).map((r) => r.id).sort()
}

async function onKick(roomId: string, participantId: string, reason: unknown = 'be nice') {
  await Room.removeParticipant(roomId, { id: participantId, reason })
}

async function onKickByIdentity(roomId: string, identity: string) {
  await Room.removeParticipant(roomId, { identity, reason: 'multi-tab' })
}

async function onCloseRoom(roomId: string) {
  await Room.close(roomId)
}

/** A new room's server view, and the last messages published just before the room closes: what the view reads. */
async function onCloseAfterSeries() {
  const roomId = `e2e-close-after-series:${crypto.randomUUID()}`
  const room = await Room.create(roomId)
  const subscribed: unknown[] = []
  room.subscribe((data) => subscribed.push(data))
  const messages = room.messages()
  const first = messages.next()
  for (const value of ['a', 'b', 'c']) await Room.publish(roomId, value)
  await Room.close(roomId)
  const reads = await Promise.all([first, messages.next(), messages.next(), messages.next()])
  return { iterated: reads.map((read) => (read.done ? 'done' : read.value.data)), subscribed }
}

/** Two server listeners on one room view: the first writes into the bytes it gets, the second records what it got. */
const watchedBinary = new Map<string, number[][]>()

async function onWatchRoomBinary(roomId: string) {
  const room = allowAll(present(await Room.get(roomId), 'the room'))
  const seen: number[][] = []
  watchedBinary.set(roomId, seen)
  watchedRooms.set(roomId, room)
  room.subscribeBinary((data) => data.fill(0))
  room.subscribeBinary((data) => seen.push([...data]))
  return room
}

async function onGetWatchedBinary(roomId: string) {
  return watchedBinary.get(roomId) ?? []
}

async function onPublishBufferAsServer(roomId: string, bytes: number[]) {
  const me = await Room.join(roomId, { meta: { name: 'Server' } })
  await me.publishBinary(Buffer.from(bytes), { retain: true })
}

/** Each write's caller changes its object or buffer right after the call, before the write settles. */
async function onSendReusingObjects(roomId: string, memberId: string) {
  const me = await Room.join(roomId, { meta: { name: 'Reuser', tags: ['a'] } })
  const message = { n: 1 }
  const published = me.publish(message)
  message.n = 2
  const sent = me.send(memberId, message)
  message.n = 3
  const systemPublished = Room.publish(roomId, message)
  message.n = 4
  const systemSent = Room.send(roomId, { id: memberId }, message)
  message.n = 5
  const meta = { name: 'Reuser', tags: ['b'] }
  const metaSet = me.setMeta(meta)
  meta.tags.push('later')
  const roomMeta = { topic: 'at-call', tags: ['x'] }
  const roomMetaSet = Room.setMeta(roomId, roomMeta)
  roomMeta.tags.push('later')
  const bytes = new Uint8Array([1, 2, 3])
  const binary = me.publishBinary(bytes)
  bytes.fill(0)
  await Promise.all([published, sent, systemPublished, systemSent, metaSet, roomMetaSet, binary])
  return me.id
}

/** A package's message to the member, then the app's: the member's side gets the package's on another route. */
async function onSendPackageMessage(roomId: string, memberId: string) {
  const me = await Room.join(roomId, { meta: { name: 'Package' } })
  await sendPrivate(me, memberId, 'e2e-field', 'from the package')
  await me.send(memberId, 'from the app')
}

/** While another member's publishes commit, a view subscribes and a member publishes at once; a member DMs one who just
 *  joined. Each records only what the member sent. */
async function onPublishRightAfterSubscribe(roomId: string) {
  const busy = await Room.join(roomId, { meta: { name: 'Busy' } })
  const me = await Room.join(roomId, { meta: { name: 'Me' } })
  const room = present(await Room.get(roomId), 'the room')
  const seen: unknown[] = []
  watched.set(roomId, seen)
  watchedRooms.set(roomId, room)
  for (let i = 0; i < 100; i++) void busy.publish(i)
  room.subscribe((data, { from }) => {
    if (from?.id === me.id) seen.push(data)
  })
  room.subscribeBinary((data, { from }) => {
    if (from.id === me.id) seen.push([...data])
  })
  await Promise.all([me.publish('t1'), me.publishBinary(new Uint8Array([1])), me.publish('t2')])
  const peer = await Room.join(roomId, { meta: { name: 'Peer' } })
  peer.listen((data) => seen.push(data))
  await me.send(peer.id, 'dm')
}

/** The rule takes longer for an earlier publish: 50 ms less the number the message or frame carries. */
async function onOpenSlowGuardRoom(roomId: string) {
  const room = present(await Room.get(roomId), 'the room')
  Room.allow(room, {
    join: true,
    meta: true,
    publish: async (_from, data) => {
      const n = data instanceof Uint8Array ? byteAt(data) : numberOf(data)
      await new Promise((resolve) => setTimeout(resolve, 50 - n))
      return true
    },
  })
  return room
}

/** 200 concurrent Room.updateMeta() calls, then 20 concurrent Room.setMeta() calls, and a member's 100 concurrent
 *  updateMeta() and setMeta() calls; returns the room meta and the member's meta as a fresh view reads them. */
async function onConcurrentMetaWrites(roomId: string) {
  const me = await Room.join<ParticipantMeta>(roomId, { meta: { name: 'Writer', round: -1 } })
  const keys = Array.from({ length: 200 }, (_, i) => i)
  await Promise.all(keys.map((i) => Room.updateMeta(roomId, { [`k${i}`]: i })))
  const afterAttributes = Object.keys(present(await Room.get(roomId), 'the room').meta)
  await Promise.all(keys.slice(0, 20).map((i) => Room.setMeta(roomId, { winner: i, [`w${i}`]: true })))
  await Promise.all(
    keys
      .slice(0, 100)
      .map((i) => (i % 10 === 0 ? me.setMeta({ name: 'Writer', round: i }) : me.updateMeta({ [`a${i}`]: i }))),
  )
  const view = present(await Room.get(roomId), 'the room')
  const member = view.getParticipant(me.id)
  return {
    afterAttributes,
    roomMeta: Object.entries(view.meta),
    memberId: me.id,
    memberMeta: Object.entries(present(member, 'the member').meta),
  }
}

/** A meta of 1,500 keys, `a0`… or `b0`…: more than one page of cells. */
const bigMeta = (prefix: string) => Object.fromEntries(Array.from({ length: 1500 }, (_, i) => [`${prefix}${i}`, i]))

const replacing = new Map<string, { timer: ReturnType<typeof setInterval>; writes: Promise<unknown>[] }>()

/** Sets a member's and the room's meta to the `a` meta, then replaces both with the `b` and `a` metas in turn every
 *  10 ms, each replace overlapping the ones before it, until `onStopReplacingMeta()`. A store slower than that, as
 *  Redis is, gets the next pair only while at most one pair is in flight, so what it queues stays bounded. */
async function onReplaceMetaInLoop(roomId: string) {
  const me = await Room.join<ParticipantMeta>(roomId, { meta: { name: 'Big', ...bigMeta('a') } })
  await Room.setMeta(roomId, bigMeta('a'))
  let round = 0
  let inFlight = 0
  const writes: Promise<unknown>[] = []
  const timer = setInterval(() => {
    if (inFlight > 2) return
    const prefix = round++ % 2 === 0 ? 'b' : 'a'
    for (const write of [me.setMeta({ name: 'Big', ...bigMeta(prefix) }), Room.setMeta(roomId, bigMeta(prefix))]) {
      inFlight++
      writes.push(write.finally(() => inFlight--))
    }
  }, 10)
  replacing.set(roomId, { timer, writes })
  return me.id
}

/** Resolves once the replaces in flight are done, so the next test's writes don't queue behind them. */
async function onStopReplacingMeta(roomId: string) {
  const { timer, writes } = entryOf(replacing, roomId)
  clearInterval(timer)
  replacing.delete(roomId)
  await Promise.allSettled(writes)
}

/** A member's `a` meta, set as its write `gen` (a replace from 9 or 99 writes keys one digit longer), read by the room's
 *  roster while `write` commits between the read's first and second page: 'before', 'after', or the keys the read got. */
async function onReadMetaAcrossWrite(roomId: string, write: 'replace' | 'replace with no keys' | 'merge', gen: number) {
  const member = await Room.join(roomId)
  for (let seq = 1; seq < gen; seq++) await member.updateMeta({ seq })
  await member.setMeta(bigMeta('a'))
  const held = holdCellPages(roomId, 'pm:', 1)
  const reading = Room.getParticipants(roomId)
  await held.reached
  const after: Record<string, unknown> = write === 'replace' ? bigMeta('b') : write === 'merge' ? bigMeta('a') : {}
  if (write === 'merge') {
    delete after.a0
    after.zz = 'new'
    await member.updateMeta({ a0: undefined, zz: 'new' })
  } else {
    await member.setMeta(after)
  }
  held.release()
  const [read] = await reading
  return metaName(present(read, 'the read member').meta, { before: bigMeta('a'), after })
}

/** Member A's meta, whose last key it wrote after member B joined with the `b` meta, read by the room's roster while a
 *  merge of A's commits between the read's first and second page: 'before', 'after', or the keys the read got. */
async function onReadSplitMetaAcrossMerge(roomId: string) {
  const member = await Room.join<Record<string, string>>(roomId, { meta: { k0: 'a', k1: 'a' } })
  await Room.join(roomId, { meta: bigMeta('b') })
  await member.updateMeta({ k2: 'a' })
  const held = holdCellPages(roomId, 'pm:', 1)
  const reading = Room.getParticipants(roomId)
  await held.reached
  await member.updateMeta({ k0: undefined, k2: undefined, zz: 'new' })
  held.release()
  const read = present(
    (await reading).find((participant) => participant.id === member.id),
    'the read member',
  )
  return metaName(read.meta, { before: { k0: 'a', k1: 'a', k2: 'a' }, after: { k1: 'a', zz: 'new' } })
}

/** The name of the meta in `named` that `meta` is, keys in order, or the keys it holds. */
function metaName(meta: Record<string, unknown>, named: Record<string, Record<string, unknown>>): string {
  const entries = JSON.stringify(Object.entries(meta))
  for (const [name, meta] of Object.entries(named)) if (JSON.stringify(Object.entries(meta)) === entries) return name
  const keys = Object.keys(meta)
  return `${keys.length} keys from ${keys[0]} to ${keys.at(-1)}`
}

const guardCalls = new Map<string, Array<{ hook: string; name: unknown; frozen: boolean; track?: string | null }>>()

/** Rules that record what they were handed: a `slow` publish waits 100 ms, a binary one is refused, and
 *  `onAfterPublish` throws for an `after` publish. */
async function onOpenRecordingGuardRoom(roomId: string) {
  const room = present(await Room.get(roomId), 'the room')
  const calls: Array<{ hook: string; name: unknown; frozen: boolean; track?: string | null }> = []
  guardCalls.set(roomId, calls)
  Room.allow(room, {
    meta: true,
    join: (member) => {
      calls.push({ hook: 'join', name: member.meta.name, frozen: Object.isFrozen(member.meta) })
      return true
    },
    publish: async (from, data, { track }) => {
      calls.push({
        hook: 'publish',
        name: from.meta.name,
        frozen: Object.isFrozen(from) && Object.isFrozen(from.meta),
        track,
      })
      if (data === 'slow') await new Promise((resolve) => setTimeout(resolve, 100))
      if (data instanceof Uint8Array) return false
      return true
    },
    send: (from, to) => {
      calls.push({ hook: 'send', name: from.meta.name, frozen: Object.isFrozen(from) && Object.isFrozen(to) })
      return true
    },
    onAfterPublish: (from, data, { track }) => {
      calls.push({
        hook: 'after-publish',
        name: from.meta.name,
        frozen: Object.isFrozen(from) && Object.isFrozen(from.meta),
        track,
      })
      if (data === 'after') throw new Error('server-listener-bug')
    },
  })
  return room
}

async function onGetGuardCalls(roomId: string) {
  return guardCalls.get(roomId) ?? []
}

const slowJoins = new Map<string, { entered: string[]; done: string[] }>()
/** The view `onOpenSlowJoinRoom()` returned, by room. */
const slowJoinRooms = new Map<string, Room>()

/** A join whose meta has `slow` waits 1 s in its rule; the names that entered the wait and that ended it are kept. */
async function onOpenSlowJoinRoom(roomId: string) {
  const room = present(await Room.get(roomId), 'the room')
  const joins: { entered: string[]; done: string[] } = { entered: [], done: [] }
  slowJoins.set(roomId, joins)
  slowJoinRooms.set(roomId, room)
  Room.allow(room, {
    meta: true,
    join: async (member) => {
      if (!member.meta.slow) return true
      joins.entered.push(textOf(member.meta.name))
      await new Promise((resolve) => setTimeout(resolve, 1000))
      joins.done.push(textOf(member.meta.name))
      return true
    },
  })
  return room
}

async function onRoomForDeferredJoin(id: string) {
  const room = await Room.create(id)
  const action = `finishJoin_${id}`
  Room.allow(room, {
    publish: true,
    meta: true,
    async join() {
      const joining = createDeferred<void>()
      onServerAction(action, async () => joining.resolve())
      cleanupState[action] = 'waiting'
      await joining.promise
      return true
    },
  })
  room.onClose(() => forgetServerAction(action))
  return room
}

/** The view `onOpenSlowJoinRoom()` returned: its rule applies to the joins made through it. */
async function onGetSlowJoinRoom(roomId: string) {
  return entryOf(slowJoinRooms, roomId)
}

async function onGetSlowJoins(roomId: string) {
  return entryOf(slowJoins, roomId)
}

/** A server view closes the room once it is empty, the cleanup the Room docs show. */
async function onCloseWhenEmpty(roomId: string) {
  const room = present(await Room.get(roomId), 'the room')
  watchedRooms.set(roomId, room)
  room.onEmpty(() => {
    void Room.close(roomId)
  })
}

async function onCreateRoomWith(roomId: string, options: { emptyTimeout?: number; departureTimeout?: number }) {
  await Room.create(roomId, options)
}

async function onCreateRoomForever(roomId: string) {
  await Room.create(roomId, { emptyTimeout: Infinity, departureTimeout: Infinity })
}

/** The page this returns the room to holds it open. */
async function onCreateRoomHeld(roomId: string) {
  return allowAll(await Room.create(roomId, { emptyTimeout: 1000 }))
}

async function onJoinAndLeaveAsServer(roomId: string) {
  const me = await Room.join(roomId, { meta: { name: 'Passing' } })
  await me.leave()
}

async function onIsOpen(roomId: string) {
  return (await Room.list({ prefix: roomId })).some((room) => room.id === roomId)
}

async function onListAsListed(prefix: string) {
  return (await Room.list({ prefix })).map((room) => room.id)
}

/** Lists the prefix while 20 rooms under it close. */
async function onListWhileClosing(prefix: string) {
  const ids = Array.from({ length: 20 }, (_, i) => `${prefix}:closing${i}`)
  await Promise.all(ids.map((id) => Room.create(id)))
  const [listed] = await Promise.all([
    Room.list({ prefix }).then(
      (rooms) => rooms.map((room) => room.id),
      (err: Error) => err.name,
    ),
    ...ids.map((id) => Room.close(id)),
  ])
  return { listed, after: await onListAsListed(prefix) }
}

/** Creates the room with a member and closes it, then creates it again, empty, closing 1 s after. */
async function onRecreate(roomId: string) {
  await Room.create(roomId, { meta: { incarnation: 1 } })
  await Room.join(roomId, { meta: { name: 'Earlier' } })
  await Room.close(roomId)
  await Room.create(roomId, { meta: { incarnation: 2 }, emptyTimeout: 1000 })
  const room = present(await Room.get(roomId), 'the room')
  return { meta: room.meta, count: room.count }
}

/** A server member that answers each DM with `{ echo }`, and refuses `refuse` with an Abort. */
async function onJoinAnswering(roomId: string) {
  const me = await Room.join(roomId, { meta: { name: 'Answering' } })
  me.listen((data) => {
    if (data === 'refuse') throw Abort('refused')
    return { echo: data }
  })
  me.listen(() => {}) // only observes: the reply stays the listener's above
  return me.id
}

/** Publishes while this server's subscriber connection is up, then while it is dropped and kept down, then once it may
 *  come back. */
async function onSubscriberDropped(roomId: string) {
  const room = allowAll(present(await Room.get(roomId), 'the room'))
  const received: unknown[] = []
  room.subscribe((data) => received.push(data))
  const me = await room.join({ meta: { name: 'Publisher' } })
  let published = 0
  const publish = async (count: number) => {
    const sent: Promise<unknown>[] = []
    for (let i = 0; i < count; i++) sent.push(me.publish(published + i))
    published += count
    await Promise.all(sent)
  }
  await publish(200)
  await whileRedisSubscribersDown(() => publish(200))
  await publish(200)
  for (let tries = 1; received.length < published && tries <= 200; tries++) await sleep(50)
  return { received: received.length, inOrder: received.every((data, i) => data === i) }
}

/** The largest message Telefunc's Redis backend takes from a member, binary and text, and a binary one past it by a
 *  byte: the ceiling counts the member's data, not what Room sends beside it. */
async function onPublishOverRedisLimit(roomId: string) {
  const largest = 28 * 1024 * 1024
  const room = present(await Room.get(roomId), 'the room')
  const me = await allowAll(room).join({ meta: { name: 'Publisher' } })
  const received: number[] = []
  room.subscribeBinary((data) => received.push(data.byteLength))
  room.subscribe((data) => received.push(String(data).length))
  await me.publishBinary(new Uint8Array(largest))
  // Serialized with its two quotes, the text is `largest` bytes.
  await me.publish('a'.repeat(largest - 2))
  const refused = await me.publishBinary(new Uint8Array(largest + 1)).catch((error: Error) => error.name)
  for (let tries = 1; received.length < 2 && tries <= 40; tries++) await sleep(50)
  return { refused, received }
}

/** What a drop reports of this room, read from Room's log until the returned function gives the log back: Room logs
 *  every room on the server, and another test's room may lose a commit of its own while the connections are down, which
 *  is a true report of that room. */
function reportOf(roomId: string, report: (reason: string) => void) {
  const logError = console.error
  const lost = `Room delivery handoff of '${roomId}' lost: `
  console.error = (...args: unknown[]) => {
    const [line] = args
    if (typeof line === 'string' && line.startsWith(lost)) report(line.slice(lost.length))
    else logError(...args)
  }
  return () => {
    console.error = logError
  }
}

/** What a case's lanes received so far, and a commit on each. */
type Lanes = { arrived: () => number; send: () => Promise<void> }

/** A case of the connections to Redis dropped under lanes at rest, from its first telefunction to its last. */
type AtRest = Lanes & {
  reported: string[]
  /** Aborted at its end, which ends its Broadcast subscriptions. */
  signal: AbortSignal
  /** Ends it: its reports and its subscriptions. */
  end: () => void
}

const atRest = new Map<string, AtRest>()

/** Keeps the case of `roomId`, whose lanes `setUp` makes, its Broadcast subscriptions ended by `signal`: once that
 *  throws, the case ends. */
async function keepAtRest(roomId: string, setUp: (signal: AbortSignal) => Promise<Lanes>): Promise<void> {
  const reported: string[] = []
  const stopReporting = reportOf(roomId, (reason) => reported.push(reason))
  // We restore the previous value because other cases, such as RedisReconnect.telefunc.ts's, install their own.
  const { onDeliveryLost } = config.broadcast
  config.broadcast.onDeliveryLost = ({ reason }) => reported.push(reason)
  const ended = new AbortController()
  const end = () => {
    stopReporting()
    config.broadcast = onDeliveryLost ? { onDeliveryLost } : {}
    ended.abort()
    atRest.delete(roomId)
  }
  try {
    atRest.set(roomId, { reported, signal: ended.signal, end, ...(await setUp(ended.signal)) })
  } catch (error) {
    end()
    throw error
  }
}

/** A subscription of each kind this server makes, and a commit on each lane, before the page drops its connections to
 *  Redis. */
async function onBusyLanes(roomId: string) {
  await keepAtRest(roomId, async (signal) => {
    const room = allowAll(present(await Room.get(roomId), 'the room'))
    const alice = await room.join({ meta: { name: 'Alice' } })
    const bob = await room.join({ meta: { name: 'Bob' } })
    const view = present(await Room.get(roomId), 'the room')
    let arrived = 0
    const arrives = () => arrived++
    room.subscribe(arrives)
    room.subscribeBinary(arrives, { track: 'shared' })
    present(view.getParticipant(alice.id), 'Alice').subscribeBinary(arrives)
    present(view.getParticipant(bob.id), 'Bob').subscribeBinary(arrives, { track: 'named' })
    alice.listen(() => 'read')
    const key = `room:at-rest:${roomId}`
    Broadcast.subscribe(key, arrives, { signal })
    Broadcast.subscribeBinary(key, arrives, { signal })
    const bytes = new Uint8Array(1)
    const send = async () => {
      await alice.publish('text')
      await alice.publishBinary(bytes, { track: 'own' })
      await bob.publishBinary(bytes, { track: 'named' })
      await bob.publishBinary(bytes, { track: 'shared' })
      await bob.send(alice.id, 'private', { ack: true })
      await Broadcast.publish(key, 'text')
      await Broadcast.publishBinary(key, bytes)
    }
    await send()
    // Its lane on the track has no start once it left.
    const carol = await room.join({ meta: { name: 'Carol' } })
    await carol.publishBinary(bytes, { track: 'shared' })
    await carol.leave()
    return { arrived: () => arrived, send }
  })
}

/** Nothing was published while the connections were down, so nothing is reported, and the lanes deliver again. */
async function onLanesAfterDrop(roomId: string) {
  const { reported, arrived, send, end } = entryOf(atRest, roomId)
  try {
    // Long enough to reconnect and read each lane's start.
    await sleep(1_000)
    const before = arrived()
    await send()
    await sleep(200)
    return { reported, arrivedAfter: arrived() - before }
  } finally {
    end()
  }
}

/** Lanes the page then rewinds Redis under, as a failover onto a replica that missed the latest writes does: a track and
 *  a key that have a commit on the replica, and the room's lane and a key that don't. */
async function onLanesBeforeRewind(roomId: string) {
  await keepAtRest(roomId, async (signal) => {
    const room = allowAll(present(await Room.get(roomId), 'the room'))
    const alice = await room.join({ meta: { name: 'Alice' } })
    let arrived = 0
    const arrives = () => arrived++
    room.subscribe(arrives)
    room.subscribeBinary(arrives, { track: 'shared' })
    const key = `room:rewound:${roomId}`
    Broadcast.subscribe(key, arrives, { signal })
    const bytes = new Uint8Array(1)
    await alice.publishBinary(bytes, { track: 'shared' })
    await Broadcast.publish(key, 'on the replica')
    // Long enough to arrive, so the store holds what the snapshot takes.
    await sleep(200)
    const send = async () => {
      await alice.publish('text')
      await alice.publishBinary(bytes, { track: 'shared' })
      await Broadcast.publish(key, 'text')
    }
    return { arrived: () => arrived, send }
  })
}

/** This server delivers past what the page's snapshot holds. */
async function onLanesPastRewind(roomId: string) {
  const entry = entryOf(atRest, roomId)
  try {
    const onlyHere = `room:flushed:${roomId}`
    Broadcast.subscribe(onlyHere, () => {}, { signal: entry.signal })
    await Broadcast.publish(onlyHere, 'not on the replica')
    await entry.send()
    // The rewind takes its record.
    atRest.set(roomId, {
      ...entry,
      send: async () => {
        await entry.send()
        await Broadcast.publish(onlyHere, 'text')
      },
    })
    await sleep(200)
  } catch (error) {
    entry.end()
    throw error
  }
}

/** A loop of awaited publishes: other work still gets its turns. */
async function onPublishLoop(roomId: string) {
  const me = await allowAll(present(await Room.get(roomId), 'the room')).join({ meta: { name: 'Loop' } })
  let turns = 0
  const timer = setInterval(() => turns++, 0)
  for (let i = 0; i < 5_000; i++) await me.publish('loop')
  clearInterval(timer)
  return { otherWorkRan: turns > 0 }
}

/** A server listener that throws, ahead of a healthy one on the same room: both hear every message. */
async function onThrowingListener(roomId: string) {
  const room = present(await Room.get(roomId), 'the room')
  let thrower = 0
  let healthy = 0
  const offs = [
    room.subscribe(() => {
      thrower++
      throw new Error('Test: a listener throws')
    }),
    room.subscribe(() => void healthy++),
  ]
  await Room.publish(roomId, 'first')
  await Room.publish(roomId, 'second')
  await sleep(300)
  for (const off of offs) off()
  return { thrower, healthy }
}

/** What each of two listeners of one handle got of Alice's frames m1…m80 on track 't': one listens to her every track,
 *  the other to every member's 't'. `startOver`: Redis loses her member order record after m40, so her frames start at
 *  place 1 again. */
async function onTwoRoutes(roomId: string, startOver: boolean) {
  const room = allowAll(present(await Room.get(roomId), 'the room'))
  const alice = await room.join({ meta: { name: 'Alice' } })
  const view = present(await Room.get(roomId), 'the room')
  const aliceHere = view.getParticipant(alice.id)
  if (aliceHere === null) throw new Error(`${roomId}'s view has no Alice`)
  const heard: Record<'everyTrack' | 'everyMember', string[]> = { everyTrack: [], everyMember: [] }
  const named = (data: Uint8Array) => `m${data[0]}`
  aliceHere.subscribeBinary((data) => void heard.everyTrack.push(named(data)))
  view.subscribeBinary((data) => void heard.everyMember.push(named(data)), { track: 't' })
  const lists = Object.values(heard)
  const frame = (n: number) => Uint8Array.from([n])
  const until = async (done: () => boolean) => {
    for (let tries = 0; !done() && tries < 400; tries++) await sleep(25)
  }
  // Both subscriptions are live once each heard a frame.
  for (let tries = 0; lists.some((list) => list.length === 0) && tries < 400; tries++) {
    await alice.publishBinary(frame(0), { track: 't' })
    await sleep(25)
  }
  await sleep(200)
  for (const list of lists) list.length = 0
  for (let n = 1; n <= 40; n++) await alice.publishBinary(frame(n), { track: 't' })
  await until(() => lists.every((list) => list.includes('m40')))
  let recordsLost = 0
  if (startOver) {
    if (redis === undefined) throw new Error('onTwoRoutes(): startOver needs REDIS_URL')
    const pattern = `*room:{${encodeURIComponent(roomId)}}:g:*:om:${encodeURIComponent(alice.id)}`
    for (const key of await redis.keys(pattern)) recordsLost += await redis.del(key)
  }
  for (let n = 41; n <= 80; n++) await alice.publishBinary(frame(n), { track: 't' })
  await until(() => lists.every((list) => list.includes('m80')))
  // Long enough for a second copy to arrive.
  await sleep(200)
  await alice.leave()
  return { recordsLost, ...heard }
}

/** A server's join on a closed room, through a handle with no listeners, so it doesn't hear of the close. */
async function onJoinClosed(roomId: string) {
  const room = await Room.create(roomId)
  await Room.close(roomId)
  return await room.join({ meta: { name: 'Late' } }).then(
    () => null,
    (error: Error) => error.message,
  )
}

/** A room that closes while a page's join waits on its rule. */
async function onOpenRoomClosedByJoin(roomId: string) {
  const room = await Room.create(roomId)
  Room.allow(room, {
    meta: true,
    join: async () => {
      await Room.close(roomId)
      return true
    },
  })
  return room
}

/** A store's save of a reply, finished by the test with `runServerAction()`. */
async function onSaveReply(roomId: string) {
  const { promise, resolve } = Promise.withResolvers<void>()
  onServerAction(`saveReply_${roomId}`, resolve)
  await promise
}

const churning = new Map<string, () => Promise<number>>()

/** Joins 2,000 members and a hidden one, then every 5 ms changes a member's meta and has a member join or leave, until
 *  `onStopChurn()`, which answers with the room's visible member count. */
async function onSeedAndChurn(roomId: string) {
  const members = await Promise.all(
    Array.from({ length: 2000 }, (_, i) => Room.join(roomId, { meta: { name: `m${i}`, n: 0 } })),
  )
  await Room.join(roomId, { meta: { name: 'Hidden' }, hidden: true })
  let tick = 0
  const passing: Awaited<ReturnType<typeof Room.join>>[] = []
  const churn: (Promise<unknown> | undefined)[] = []
  const timer = setInterval(() => {
    tick++
    churn.push(present(members[tick % members.length], 'a churning member').updateMeta({ n: tick }))
    if (tick % 2 === 0) {
      churn.push(Room.join(roomId, { meta: { name: `p${tick}` } }).then((member) => passing.push(member)))
    } else {
      churn.push(passing.shift()?.leave())
    }
  }, 5)
  churning.set(roomId, async () => {
    clearInterval(timer)
    // A write still in flight lands after the count, or once the page has closed the room, otherwise.
    await Promise.all(churn)
    await Promise.all(passing.map((member) => member.leave()))
    return present(await Room.get(roomId), 'the room').count
  })
}

async function onStopChurn(roomId: string) {
  return await entryOf(churning, roomId)()
}

/** A view subscribes and a member publishes `count` messages of `bytes` bytes in the same turn: Redis's SUBSCRIBE round
 *  trip keeps the view's new subscription short of ready, so the commits wait until it is. */
async function onPublishWhileEstablishing(roomId: string, count: number, bytes: number) {
  const me = await Room.join(roomId, { meta: { name: 'Me' } })
  const room = present(await Room.get(roomId), 'the room')
  const seen: string[] = []
  watched.set(roomId, seen)
  watchedRooms.set(roomId, room)
  room.subscribe((data, { from }) => {
    if (from?.id === me.id) seen.push(present(textOf(data)[0], 'its first character'))
  })
  const publishes = Array.from({ length: count }, (_, i) =>
    me.publish(`${i + 1}`.padEnd(bytes, '.')).then(
      () => 'sent',
      (err: Error) => err.name,
    ),
  )
  return await Promise.all(publishes)
}

const serverPublishers = new Map<string, { refs: unknown[]; reads: NamedDemand[][] }>()

/** A participant on the server, `Pub`, and its `demand` as each of its `onChange` calls read it. */
async function onPublishOnServer(roomId: string) {
  const room = present(await Room.get(roomId), 'the room')
  const pub = await room.join({ meta: { name: 'Pub' } })
  const reads: NamedDemand[][] = []
  pub.onChange(() => reads.push(demandNames(pub)))
  serverPublishers.set(roomId, { refs: [room, pub], reads })
  return pub.id
}

async function onServerPublisherReads(roomId: string) {
  return entryOf(serverPublishers, roomId).reads
}

/** A hidden participant the page holds. */
async function onJoinHiddenHeld(roomId: string) {
  return await present(await Room.get(roomId), 'the room').join({ hidden: true, meta: { name: 'Ghost' } })
}

const serverWatchers = new Map<string, LocalParticipant>()

/** A server-side room, `names` joined through it one after the other, that receives `tracks` of every member, all in
 *  one task. */
async function onWatchAsServer(roomId: string, names: string[], tracks: string[]) {
  const room = present(await Room.get(roomId), 'the room')
  for (const name of names) serverWatchers.set(`${roomId} ${name}`, await room.join({ meta: { name } }))
  for (const track of tracks) room.subscribeBinary(() => {}, { track })
  watchedRooms.set(`${roomId} ${names.join()} ${tracks.join()}`, room)
}

/** The participant `onWatchAsServer()` joined as `name` takes the name `newName`. */
async function onRenameWatcher(roomId: string, name: string, newName: string) {
  await entryOf(serverWatchers, `${roomId} ${name}`).setMeta({ name: newName })
}

async function onSetWatcherPresence(roomId: string, name: string, state: Record<string, unknown>) {
  entryOf(serverWatchers, `${roomId} ${name}`).setPresence(state)
}

async function onWatcherLeaves(roomId: string, name: string) {
  await entryOf(serverWatchers, `${roomId} ${name}`).leave()
  serverWatchers.delete(`${roomId} ${name}`)
}
