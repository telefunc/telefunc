export {
  ROOM_CHANNEL_CONFIG,
  testRoom,
  testRoomGuard,
  testRoomFailingBackend,
  testRoomMetaReads,
  testRoomAckTimeout,
  testRoomSmallMemory,
  testRoomPublishHold,
  testRoomLongWaits,
  testRoomRedisSubscriberDropped,
  testRoomRedisOrderStartsOver,
  testRoomRedisPublishLimit,
  testRoomStaleRead,
  testRoomListenerContext,
}
import { page, test, expect, expectLog, autoRetry, getServerUrl, sleep } from '@brillout/test-e2e'
import type { Response, WebSocket } from 'playwright-chromium'
import { startFaultyLink } from '../../faulty-link'
import { navigate, getResult, retryOnNetworkChange } from '../../e2e-utils'
import { serverState, runServerAction, cutWire, forceServerGc } from '../../control'
import { getRedisChannels } from '../../backendControl'
import type { LaneView } from '../../lane'
import { newCDPSession } from '../../../utils'
import { fieldOf, listOf, numberOf, present, textAt } from '../../../checked'
import type { NamedDemand } from './demandNames'
import { TAG } from '../../../../packages/telefunc/wire-protocol/wire/tags'

/** A closed tab leaves its room only after `reconnectTimeout`: long enough for a page whose connection a test cuts. */
const ROOM_CHANNEL_CONFIG = { reconnectTimeout: 10_000 }
const CLOSED_TAB_WAIT = { timeout: 40_000 }

type ChatResult = {
  events: string[]
  received: Array<{ text: string; from: string }>
  updates: unknown[]
  countAfterJoin: number
  count: number
  ack: { key: string; seq: number }
  snapshotChanged: boolean
  snapshotStable: boolean
  changes: number
}

type ParticipantResult = {
  received: Array<{ text: string; from: string }>
  count: number
  remoteMetaName: string | null
  localMetaName: string | null
  localIdentity: string | null
  remoteIdentity: string | null
  dms: Array<{ data: string; fromAlly: boolean }>
}

type BinaryResult = {
  frames: Array<{
    size: number
    firstByte: number
    fromSelf: boolean
    track: string
    meta: Record<string, unknown> | null
  }>
  cameraOnly: number[]
  defaultOnly: number[]
}

type GuardResult = {
  issues: number
  joinError: string | null
  joinMetaError: string | null
  publishError: string | null
  trackError: string | null
  sendError: string | null
  metaError: string | null
  leaveCause: string
  unansweredError: string | null
  leftOut: Record<'join' | 'publish' | 'publishBinary' | 'send' | 'meta', string | null>
  meta: unknown
  viewerMeta: unknown
  received: string[]
  inbox: string[]
  presence: unknown[]
}

type AdminResult = {
  published: Array<{ data: string; fromRoom: boolean }>
  system: Array<{ data: string; fromRoom: boolean }>
  receipt: { seq: number; timestamp: number }
  kicked: boolean
  kickCause: string | null
  closed: boolean
  isClosed: boolean
  count: number
}

/** What a view received after its page's participant was removed, and how often it closed. */
type RemovedView = { text: string[]; closes: number; closeCause: unknown; isClosed: boolean }
/** The same, and how the page's participant left. */
type RemovedMe = RemovedView & { myCause: unknown }

/** What a view received of messages, of track `cam` and of the lossy track `cursor`. */
type OwnTrack = { text: string[]; frames: number[]; lossy: number[] }

/** What a view receives of `Other`'s messages and frames, beside a `me` whose own it doesn't get back. */
const othersOnly: OwnTrack = { text: ['hello', 'bye'], frames: [1, 9], lossy: [1, 9] }

type MemberResult = {
  hasMember: boolean
  memberName: string | null
  sameObject: boolean
  listedOnServer: string[]
}

/** `cam` received by `watchers` and `watcherCount` people in all. */
const cam = (watchers: string[], watcherCount: number): NamedDemand => ({ track: 'cam', watchers, watcherCount })

/** `settled` runs once, after the result passed `validate`: a check that no retry may hide. */
function testRoomScenario<Result>(
  id: string,
  name: string,
  validate: (result: Result) => void | Promise<void>,
  settled?: () => Promise<void>,
) {
  test(name, async () => {
    try {
      await retryOnNetworkChange(async (cut) => {
        await navigate(`${getServerUrl()}/room`)
        await page.click(`#test-room-${id}`)
        await autoRetry(async () => {
          if (!cut()) await validate(await getResult<Result>('#room-result'))
        })
        if (!cut()) await settled?.()
      })
    } finally {
      // The page leaves with its connection, so a later test that kills its server meets no page errors.
      await page.goto('about:blank')
    }
  })
}

/** A card whose recipient saves its reply to an acknowledged DM, and whose second button acts meanwhile. */
type AckDmWhileSaving = {
  id: string
  /** The card's second button, clicked while the reply saves. */
  button: string
  name: string
  meanwhile: object
  after: object
}

function testRoomAckDmWhileSaving({ id, button, name, meanwhile, after }: AckDmWhileSaving) {
  test(name, async () => {
    await navigate(`${getServerUrl()}/room`)
    try {
      await page.click(`#test-room-${id}`)
      let roomId = ''
      await autoRetry(async () => {
        const r = await getResult<{ roomId: string; saving?: boolean }>('#room-result')
        expect(r.saving).toBe(true)
        roomId = r.roomId
      })
      await page.click(`#test-room-${id}-${button}`)
      await autoRetry(async () => {
        expect(await getResult('#room-result')).deep.equal({ roomId, ...meanwhile })
      })
      await runServerAction(`saveReply_${roomId}`)
      await autoRetry(async () => {
        expect(await getResult('#room-result')).deep.equal(after)
      })
    } finally {
      await page.goto('about:blank')
    }
  })
}

/** Reads of a member's meta of more than a page that a write overlaps, on any backend: the Redis lanes run them too. */
function testRoomMetaReads() {
  testRoomScenario<Record<string, string>>(
    'meta-across-write',
    "room: a read of a member's meta of more than a page gets it before or after a replace, a replace with no keys or a merge that commits between its pages, a replace from generation 9 or 99 included",
    (reads) => {
      expect(Object.keys(reads)).deep.equal([
        'replace with no keys from 1',
        'merge from 1',
        'replace from 9',
        'replace from 99',
      ])
      expect(Object.entries(reads).filter(([, read]) => read !== 'before' && read !== 'after')).deep.equal([])
    },
  )
  testRoomScenario<{ read: string }>(
    'split-meta-across-merge',
    "room: a read of a member's meta whose keys another member's meta of more than a page split gets it before or after a merge that commits between the read's pages",
    (r) => {
      expect(['before', 'after']).toContain(r.read)
    },
  )
}

/** What one client holds through one room view: the participants it joins and the named tracks each publishes on. */
function testRoomLimits() {
  testRoomScenario<{ joined: number; errors: string[]; count: number; still: boolean }>(
    'members-cap',
    'room: one room view joins at most 4,096 participants: the join past them rejects, and the ones it joined keep working',
    (r) => {
      expect(r).deep.equal({
        joined: 4096,
        errors: ['A room view joins at most 4096 participants'],
        count: 4096,
        still: true,
      })
    },
  )
  testRoomScenario<{ accepted: number; errors: string[]; retained: number }>(
    'tracks-cap',
    'room: a participant publishes on at most 4,096 named tracks: the publish on one past them rejects, and its tracks keep working',
    (r) => {
      expect(r).deep.equal({
        accepted: 4096,
        errors: ['A participant publishes on at most 4096 named tracks'],
        retained: 4096,
      })
    },
  )
}

/** Someone with the chat open in a browser of their own: `join` as a guest, `sign-in`, or `watch` unseen. */
async function openChat(chatId: string, name: string, how: 'join' | 'sign-in' | 'watch') {
  const context = await present(page.context().browser(), 'the browser').newContext()
  const tab = await context.newPage()
  let presenceFrames = 0
  tab.on('websocket', (ws) => {
    ws.on('framereceived', ({ payload }) => {
      const text = payload.toString()
      if (text.includes('"__r":"presence"') && !text.includes('"entries":[]')) presenceFrames++
    })
  })
  await navigate(`${getServerUrl()}/room?chat=${encodeURIComponent(chatId)}&as=${name}`, undefined, tab)
  await tab.click(`#chat-${how}`)
  await tab.waitForSelector('#chat-status')
  const sees = async () => ({
    status: await tab.textContent('#chat-status'),
    members: await tab.locator('#chat-members li').allTextContents(),
  })
  /** The chat's activity lines about `who`: a test's cut drops every page's connection for a moment. */
  const activity = async (who: string) =>
    (await tab.locator('#chat-activity li').allTextContents()).filter((line) => line.startsWith(who))
  /** What the chat shows the others typing. */
  const typing = () => tab.locator('#chat-typing li').allTextContents()
  return { context, tab, sees, activity, typing, presenceFrames: () => presenceFrames }
}

function testRoomGuard() {
  testRoomScenario<GuardResult>(
    'guard',
    'room: a page may do what the telefunction that returned the room allows, each caller its own, and server code acts without a permission',
    (result) => {
      expect(result.issues).toBe(1)
      expect(result.joinError).toBe('blocked join of Banned')
      expect(result.leaveCause).toBe('Abort("blocked join of Banned")')
      const { joinMetaError, publishError, trackError, sendError, metaError } = result
      for (const error of [joinMetaError, publishError, trackError, sendError, metaError]) {
        expect(error).toContain('NOT_ALLOWED: ')
        expect(error).not.toContain('Room.allow(')
      }
      expect(result.unansweredError).toContain('INTERNAL: ')
      expectLog('Room.allow() send() should return true or false')
      // Each names what to write.
      const { join, publish, publishBinary, send, meta } = result.leftOut
      for (const error of Object.values(result.leftOut)) expect(error).toContain('NOT_ALLOWED: ')
      expect(join).toContain('Room.allow(room, { join: true })')
      expect(publish).toContain('Room.allow(room, { publish: true })')
      expect(publishBinary).toContain('Room.allow(room, { publish: true })')
      expect(send).toContain('Room.allow(room, { send: true })')
      expect(meta).toContain('Room.allow(room, { meta: true })')
      expect(result.meta).deep.equal({ name: 'Mallory', status: 'here' })
      expect(result.viewerMeta).deep.equal({ name: 'Viewer', status: 'set by the server' })
      expect(result.received).deep.equal(['from the server', 'fine'])
      expect(result.inbox).deep.equal(['psst'])
      expect(result.presence).deep.equal([['Peer', { status: 'here' }]])
      expectLog('Room.allow(room, { presence: true })')
    },
  )
}

function testRoom(lane: LaneView) {
  if (lane.transports[0] === 'ws') testRoomMalformedAnswer()
  testRoomPresence(lane)

  testRoomScenario<{ first: string; outcomes: string[]; got: string[] }>(
    'dm-overflow',
    'room: DMs to a page before its first listen() are held within 2 MiB and delivered on listen(); past it the oldest is dropped and its acknowledged send rejects',
    (r) => {
      expect(r.first).toBe('rejected')
      expect(r.outcomes).deep.equal(['rejected', 'answered', 'answered'])
      expect(r.got).deep.equal(['2', '3'])
    },
  )
  testRoomScenario<{
    unchanged: boolean
    received: string[]
    onServer: string[]
    stopped: boolean
    abortedWithReason: boolean
  }>('signals', 'room: abort removes registrations, and iterated messages keep their sender and track', (result) => {
    expect(result).deep.equal({
      unchanged: true,
      received: [
        'binary Alice camera: 1 {"frame":1}',
        'binary Alice screen: 2 null',
        'binary Bob camera: 3 null',
        'text Alice: hello',
        'text Bob: hi',
      ],
      onServer: ['binary Alice: 1', 'binary Alice: 2', 'binary Bob: 3', 'text Alice: hello', 'text Bob: hi'],
      stopped: true,
      abortedWithReason: true,
    })
  })
  testRoomScenario<ChatResult>('chat', 'room: join, publish with sender identity, setMeta, leave', (result) => {
    expect(result.events).deep.equal(['join:Alice', 'leave:Alice'])
    expect(result.countAfterJoin).toBe(1)
    expect(result.count).toBe(0)
    expect(result.received).deep.equal([{ text: 'hello', from: 'Alice' }])
    expect(result.ack.key).match(/^e2e-chat:/)
    expect(result.ack.seq).greaterThan(0)
    expect(result.updates).deep.equal([
      [42, true],
      [42, false],
    ])
    expect(result.snapshotChanged).toBe(true)
    expect(result.snapshotStable).toBe(true)
    expect(result.changes).greaterThan(0)
  })
  testRoomScenario<{ received: string[] }>(
    'retain',
    'room: a retained message reaches a subscriber that joins after it was published',
    (r) => {
      // Retained replay begins only after subscription readiness.
      expect(r.received).deep.equal(['pinned'])
    },
  )
  testRoomScenario<ParticipantResult>(
    'participant',
    'room: server-joined participant publishes, updates metadata, receives a DM',
    (result) => {
      expect(result.received).deep.equal([{ text: 'from-bob', from: 'Bob' }]) // the DM never hit the room stream
      expect(result.count).toBe(2) // Bob + Ally
      expect(result.localIdentity).toBe('user:Bob')
      expect(result.remoteIdentity).toBe('user:Bob')
      expect(result.remoteMetaName).toBe('Bobby')
      expect(result.localMetaName).toBe('Bobby')
      expect(result.dms).deep.equal([{ data: 'psst', fromAlly: true }])
    },
  )
  testRoomScenario<BinaryResult>('binary', 'room: binary frames round-trip', (result) => {
    expect(result.frames.length).toBe(4)
    expect(result.frames.map((f) => f.size)).deep.equal([64, 64, 64, 32])
    expect(result.frames.map((f) => f.firstByte)).deep.equal([1, 2, 3, 9])
    for (const frame of result.frames) expect(frame.fromSelf).toBe(true)
    expect(result.frames.map((f) => f.track)).deep.equal(['main', 'main', 'main', 'camera'])
    expect(result.frames.map((f) => f.meta)).deep.equal([null, null, null, { key: true }])
    expect(result.cameraOnly).deep.equal([9])
    expect(result.defaultOnly).deep.equal([1, 2, 3])
  })
  testRoomScenario<{ seen: number[][]; serverSeen: number[][]; lateSeen: number[][] }>(
    'own-bytes',
    "room: each binary listener gets bytes of its own, so one that writes into them or transfers them leaves the next one's, a late subscriber's and the page's intact",
    (r) => {
      expect(r.seen).deep.equal([
        [1, 2, 3, 4],
        [5, 6, 7, 8],
      ])
      expect(r.serverSeen).deep.equal([
        [1, 2, 3, 4],
        [5, 6, 7, 8],
      ])
      expect(r.lateSeen).deep.equal([[5, 6, 7, 8]]) // the retained frame, as published
    },
  )
  testRoomScenario<{
    messages: Array<{ data: unknown; from: string }>
    frames: number[][]
    systemMessages: unknown[]
    dms: unknown[]
    reuserTags: string[] | null
    roomTags: string[] | null
  }>(
    'at-call',
    'room: a write goes out as it was at the call, though its caller changes the object or buffer right after',
    (r) => {
      expect(r.messages).deep.equal([
        { data: { n: 10 }, from: 'Me' },
        { data: { n: 11 }, from: 'Me' },
        { data: { n: 1 }, from: 'Reuser' },
      ])
      expect(r.frames).deep.equal([[1, 2, 3]])
      expect(r.systemMessages).deep.equal([{ n: 3 }])
      expect(r.dms).to.have.deep.members([{ n: 2 }, { n: 4 }])
      expect(r.reuserTags).deep.equal(['b'])
      expect(r.roomTags).deep.equal(['x'])
    },
  )
  testRoomScenario<{ dms: string[]; packaged: unknown[] }>(
    'package-message',
    "room: a package's private message reaches the package on the page holding its recipient, joined there or returned alone, never the app's listen()",
    (r) => {
      expect(r.dms).to.have.members(['me: from the app', 'alone: from the app'])
      expect(r.packaged).deep.equal(['from the package', 'from the package'])
    },
  )
  testRoomScenario<{ seen: unknown[]; serverSeen: unknown[] }>(
    'right-after',
    'room: a publish right after subscribing, and a DM right after its recipient joined, arrive, each kind in call order',
    (r) => {
      // Text and binary travel apart: only each kind's own order is kept.
      const texts = (list: unknown[]) => list.filter((data) => typeof data === 'string')
      expect(texts(r.serverSeen)).deep.equal(['t1', 't2', 'dm'])
      expect(r.serverSeen.filter(Array.isArray)).deep.equal([[1]])
      expect(texts(r.seen)).deep.equal(['p1', 'p2'])
      expect(r.seen.filter(Array.isArray)).deep.equal([[2]])
    },
  )
  testRoomScenario<{ texts: number[]; frames: number[] }>(
    'call-order',
    "room: a member's publishes arrive in the order it called them, though the rule takes longer for the earlier ones",
    (r) => {
      const numbers = Array.from({ length: 20 }, (_, i) => i)
      expect(r.texts).deep.equal(numbers)
      expect(r.frames).deep.equal(numbers)
    },
  )
  testRoomScenario<{
    stored: { afterAttributes: string[]; roomMeta: [string, unknown][]; memberMeta: [string, unknown][] }
    roomMeta: [string, unknown][]
    otherRoomMeta: [string, unknown][]
    memberMeta: [string, unknown][]
    otherMemberMeta: [string, unknown][]
  }>(
    'meta-race',
    'room: concurrent meta writes from many callers each apply, and every view ends on the stored meta in its key order',
    (r) => {
      const { afterAttributes, roomMeta, memberMeta } = r.stored
      expect(afterAttributes.length).toBe(201) // the created `topic`, then all 200 keys
      expect(afterAttributes[0]).toBe('topic')
      // One Room.setMeta() won whole: its own two keys, in its order.
      const winner = numberOf(present(roomMeta[0], 'the first key')[1])
      expect(roomMeta).deep.equal([
        ['winner', winner],
        [`w${winner}`, true],
      ])
      // A member's writes apply in call order: its last setMeta(), then the updateMeta() calls after it.
      expect(memberMeta).deep.equal([
        ['name', 'Writer'],
        ['round', 90],
        ...Array.from({ length: 9 }, (_, i) => [`a${91 + i}`, 91 + i]),
      ])
      expect(r.roomMeta).deep.equal(roomMeta)
      expect(r.otherRoomMeta).deep.equal(roomMeta)
      expect(r.memberMeta).deep.equal(memberMeta)
      expect(r.otherMemberMeta).deep.equal(memberMeta)
    },
  )
  testRoomScenario<{ reads: string[] }>(
    'meta-replace',
    "room: a read of a room's or member's meta of more than a page, while it is replaced, gets the meta before or after the replace, never a mix or none",
    (r) => {
      expect(r.reads.length).toBe(12)
      for (const read of r.reads) expect(['a', 'b']).toContain(read)
    },
  )
  testRoomMetaReads()
  testRoomLimits()
  testRoomScenario<{ names: unknown[]; otherNames: unknown[]; viewName: unknown; otherViewName: unknown }>(
    'sender',
    'room: a meta write made while a publish waits on its rule applies on every view, and the publish arrives once',
    (r) => {
      expect(r.names.length).toBe(1)
      expect(r.otherNames.length).toBe(1)
      expect(r.viewName).toBe('B')
      expect(r.otherViewName).toBe('B')
    },
  )
  testRoomScenario<{
    binaryError: string | null
    afterHookAck: boolean | string
    calls: Array<{ hook: string; name: unknown; frozen: boolean; track?: string | null }>
  }>(
    'guard-calls',
    "room: rules get a frozen sender and never a stand-in for a member that left; a refused binary publish rejects; an after-hook that throws keeps the publish; both hooks get a message's track",
    (r) => {
      const tracks = (hook: string) => r.calls.filter((call) => call.hook === hook).map((call) => call.track)
      expect(tracks('publish')).include('cursor')
      expect(tracks('after-publish')).include('cursor')
      expect(r.binaryError).toContain('NOT_ALLOWED: ')
      expect(r.afterHookAck).toBe(true)
      expect(r.calls.filter((call) => call.hook === 'join').map((call) => call.name)).deep.equal(['G', 'P'])
      expect(r.calls.filter((call) => call.hook === 'send').map((call) => call.name)).deep.equal(['G'])
      for (const call of r.calls) expect(call).deep.include({ frozen: true })
      for (const call of r.calls.filter((call) => call.hook === 'publish')) expect(call.name).toBe('G')
    },
  )
  testRoomScenario<{ mine: [string, unknown][]; remote: [string, unknown][] }>(
    'own-meta-race',
    "room: a page's own member ends on the meta its unawaited writes stored, in call order, as other views do",
    (r) => {
      const stored = [['name', 'Mine'], ['round', 15], ...Array.from({ length: 4 }, (_, i) => [`m${16 + i}`, 16 + i])]
      expect(r.mine).deep.equal(stored)
      expect(r.remote).deep.equal(stored)
    },
  )
  testRoomScenario<{ onServer: { isBytes: boolean[] }; onPage: unknown[] }>(
    'meta-bytes',
    "room: bytes in a room's and a member's meta stay bytes, on the server and on the page",
    (r) => {
      expect(r.onServer.isBytes).deep.equal([true, true])
      expect(r.onPage).deep.equal([[1, 2, 3], [4, 5, 6], [7, 8], [9], [10]])
    },
  )
  testRoomScenario<{
    leave: string
    kick: string
    close: string
    atLeave: { cause: string; isClosed: boolean; count: number } | null
    unsubscribeInOnClose: string | null
    closeCause: unknown
    snapshots: boolean[]
    lateOnClose: unknown
    lateAbortListeners: number
    closedAfterSeries: { iterated: unknown[]; subscribed: unknown[] }
    isClosed: boolean[]
  }>(
    'close-handles',
    'room: a leave or kick that empties a room onEmpty closes resolves, and Room.close() ends every handle: the leave callback sees the room closed and empty, onChange sees it closed once, an unsubscribe in onClose returns, an onClose added after fires, an onChange or subscribe added after holds nothing, and a server view reads what was published just before the close',
    (r) => {
      expect(r.leave).toBe('resolved')
      expect(r.kick).toBe('resolved')
      expect(r.close).toBe('resolved')
      expect(r.isClosed).deep.equal([true, true])
      expect(r.atLeave).deep.equal({ cause: 'null', isClosed: true, count: 0 })
      expect(r.unsubscribeInOnClose).toBe('returned')
      expect(r.closeCause).toBe('null')
      expect(r.snapshots).deep.equal([true])
      expect(r.lateOnClose).toBe('null')
      expect(r.lateAbortListeners).toBe(0)
      expect(r.closedAfterSeries).deep.equal({ iterated: ['a', 'b', 'c', 'done'], subscribed: ['a', 'b', 'c'] })
    },
  )
  testRoomScenario<{
    order: string[]
    whileClosing: { listed: string[] | string; after: string[] }
    recreated: { meta: unknown; count: number }
    recreatedOpen: boolean
  }>(
    'list-races',
    'room: Room.list() lists in code point order and skips rooms that close during it; a room created again after its close starts fresh and still closes by itself',
    (r) => {
      expect(r.order).deep.equal(['B', 'Z', 'a', 'b', 'é'])
      expect(Array.isArray(r.whileClosing.listed)).toBe(true) // a list, not an error
      expect(r.whileClosing.after).deep.equal([])
      expect(r.recreated).deep.equal({ meta: { incarnation: 2 }, count: 0 })
      expect(r.recreatedOpen).toBe(false)
    },
  )
  testRoomScenario<{ otherWorkRan: boolean }>(
    'publish-loop',
    'room: a loop of awaited publishes leaves the event loop its turns',
    (r) => {
      expect(r.otherWorkRan).toBe(true)
    },
  )
  testRoomScenario<{ thrower: number; healthy: number }>(
    'throwing-listener',
    'room: a server listener that throws is reported, and the listener beside it and the messages after it still arrive',
    (r) => {
      expect(r).deep.equal({ thrower: 2, healthy: 2 })
      expectLog('Test: a listener throws')
    },
  )
  testRoomScenario<TwoRoutes>(
    'two-routes',
    "room: a handle that hears a member's track through her every track and every member's track gets each of her frames once on each listener",
    (r) => {
      expect(r).deep.equal(twoRoutesHeard(0))
    },
  )
  testRoomScenario<{ onServer: string | null; duringRule: string | null }>(
    'join-closed',
    "room: a join through a handle that hasn't heard of its room's close fails as closed, without logging anything; so does a page's whose rule closes the room",
    (r) => {
      expect(r.onServer).toBe('Room is closed: <id>:server')
      expect(r.duringRule).toBe('ROOM_CLOSED: Room is closed: <id>:rule')
    },
  )
  testRoomScenario<{
    fromPage: unknown
    fromPageUnsendable: unknown
    fromServer: unknown
    fromHeld: unknown
    fromHeldBytes: number[] | null
    fromHeldUnsendable: unknown
    fromObserved: unknown
    fromCompeting: unknown
    refused: unknown
    unhandled: string[]
  }>(
    'ack-dm',
    "room: an acknowledged DM resolves with its recipient's reply, from a page, a server member or a server member a page holds, and rejects with the recipient's Abort, or an error when a reply from a page or from a server member a page holds can't be serialized, without an unhandled rejection",
    (r) => {
      expect(r.fromPage).deep.equal({ echo: 'hi' })
      expect(r.fromPageUnsendable).toBe("Internal client room error — see the recipient's client logs")
      expect(r.fromServer).deep.equal({ echo: 'hi' })
      expect(r.fromHeld).toBe('pong')
      expect(r.fromHeldBytes).deep.equal([11, 22])
      expect(r.fromHeldUnsendable).toBe("Internal client room error — see the recipient's client logs")
      expect(r.fromObserved).toBe('ok')
      expect(r.fromCompeting).toBe('Only one listen() callback may return a reply')
      expect(r.refused).toBe('refused')
      expect(r.unhandled).deep.equal([])
    },
  )
  testRoomAckDmWhileSaving({
    id: 'ack-dm-close',
    button: 'chat',
    name: 'room: a server member a page holds and closes while it saves its reply to an acknowledged DM sends the reply, and the close finishes after it',
    meanwhile: { closing: true },
    after: { answer: 'bye', closed: true },
  })
  testRoomAckDmWhileSaving({
    id: 'ack-dm-close-view',
    button: 'chat',
    name: 'room: a member a page joined, whose room view the page closes while the member saves its reply to an acknowledged DM, sends the reply, and the close finishes after it',
    meanwhile: { closing: true },
    after: { answer: 'bye', closed: true },
  })
  testRoomAckDmWhileSaving({
    id: 'ack-dm-hang-up',
    button: 'now',
    name: "room: an acknowledged DM to a server member a page holds rejects with the member's leave at once when the page aborts it while it saves its reply, with no unhandled rejection after the save",
    meanwhile: { fromHangingUp: 'Participant left the room' },
    after: { fromHangingUp: 'Participant left the room', unhandled: [] },
  })
  testRoomScenario<{ listed: number; serverCount: number; count: number; emptied: boolean }>(
    'roster-churn',
    'room: a page opening a room of 2,000 members while members join, leave and change meta gets its roster, counts only visible members, and sees no empty room',
    (r) => {
      expect(r.listed).greaterThanOrEqual(2000)
      expect(r.serverCount).toBe(2001) // 2,000 members and the page's; not the hidden one
      expect(r.count).toBe(r.serverCount)
      expect(r.emptied).toBe(false)
    },
  )
  testRoomScenario<{ closed: number; reported: string[] }>(
    'close-while-subscribing',
    'room: a room closed while a view of it subscribes closes the view, and no bug is reported',
    (r) => {
      expect(r).deep.equal({ closed: 10, reported: [] })
    },
  )
  testRoomScenario<MemberResult>(
    'member',
    'room: a returned RemoteParticipant is the same object as the room view, and a server lists it at once after Room.get()',
    (result) => {
      expect(result.hasMember).toBe(true)
      expect(result.memberName).toBe('Viewed')
      expect(result.sameObject).toBe(true) // ref-identity binds the view to its room
      expect(result.listedOnServer).deep.equal(['Viewed'])
    },
  )
  testRoomScenario<{ identity: string; hidden: string; listHidden: string }>(
    'server-only',
    "room: a page's join({ identity }), join({ hidden }) and getParticipants({ hidden }) fail with what only a server may do",
    (r) => {
      expect(r.identity).toContain('[@telefunc/room][Wrong Usage] join() options.identity')
      expect(r.hidden).toContain('[@telefunc/room][Wrong Usage] join() options.hidden')
      expect(r.listHidden).toContain('[@telefunc/room][Wrong Usage] Hidden participants')
    },
  )
  testRoomScenario<{ arrived: unknown; joins: unknown[] }>(
    'complete-room',
    'room: a page gets a room with its participants: on the next line both reads list them and the snapshot shows them, and a later join reaches onJoin',
    (r) => {
      expect(r.arrived).deep.equal({ listed: ['A', 'B'], shown: ['A', 'B'], count: 2, one: 'A' })
      expect(r.joins).deep.equal(['C'])
    },
  )
  testRoomScenario<{
    kept: boolean[]
    replaced: boolean
    status: (string | null)[]
    fromA: unknown[]
    revived: { sameObject: boolean; name: string }
  }>(
    'snapshot-grid',
    "room: a snapshot's participants act as the participants, and one that changes is the only one replaced",
    (r) => {
      expect(r.kept).deep.equal([true, true])
      expect(r.replaced).toBe(true)
      expect(r.status).deep.equal([null, 'away'])
      expect(r.fromA).deep.equal(['from A'])
      expect(r.revived).deep.equal({ sameObject: true, name: 'C' })
    },
  )
  testRoomGuard()
  testRoomScenario<{
    guest: object
    roomMetaRefused: boolean
    okAck: boolean
    joinBadError: string | null
    scoreError: string | null
    guestBadError: string | null
    metaBadError: string | null
    badError: string | null
    trackBadError: string | null
    received: string[]
    presence: unknown[]
    tooLarge: boolean
  }>('shield', 'room: the declared types are shielded at runtime', (r) => {
    expect(r.guest).deep.equal({ name: 'Renamed', id: 'u1' })
    expect(r.okAck).toBe(true)
    expect(r.roomMetaRefused).toBe(true)
    expect(r.joinBadError).toBe('ShieldValidationError')
    expect(r.scoreError).toBe('ShieldValidationError')
    expect(r.guestBadError).toBe('ShieldValidationError')
    expect(r.metaBadError).toBe('ShieldValidationError')
    // The generated shield rejects malformed ingress through the publish promise.
    expect(r.badError).toBe('ShieldValidationError')
    expect(r.trackBadError).toBe('ShieldValidationError')
    expect(r.received).deep.equal(['hi'])
    expect(r.presence).deep.equal([['B', { x: 1 }]])
    expect(r.tooLarge).toBe(true)
  })
  testRoomScenario<AdminResult>(
    'admin',
    "room: the server's messages, admin kick and close reach the client",
    (result) => {
      expect(result.published).deep.equal([{ data: 'maintenance', fromRoom: true }])
      expect(result.system).deep.equal([{ data: 'welcome', fromRoom: true }])
      expect(result.receipt.seq).greaterThan(0) // its place in the member's inbox
      expect(result.receipt.timestamp).greaterThan(0)
      expect(result.kicked).toBe(true) // LocalParticipant.onLeave fired on removeParticipant()
      expect(result.kickCause).toBe('Abort("be nice")')
      expect(result.closed).toBe(true) // Room.onClose fired on close()
      expect(result.isClosed).toBe(true)
      expect(result.count).toBe(0)
    },
  )
  test("room: the server's send to a user reaches each of its tabs once, and resolves to one receipt per tab", async () => {
    await navigate(`${getServerUrl()}/room`)
    await page.click('#test-room-send-identity')
    let roomId = ''
    await autoRetry(async () => {
      roomId = (await getResult<{ roomId: string }>('#room-result')).roomId
      expect(roomId).match(/^e2e-send-identity:/)
    })
    const browser = page.context().browser()
    if (browser === null) throw new Error('The test page has no browser to open tabs in')
    const context = await browser.newContext()
    const tabs = [await context.newPage(), await context.newPage()]
    const tabResult = async (tab: (typeof tabs)[number]) => JSON.parse(await tab.innerText('#room-result'))
    try {
      for (const tab of tabs) {
        await navigate(`${getServerUrl()}/room?roomId=${encodeURIComponent(roomId)}`, undefined, tab)
        await tab.click('#test-room-send-identity-held')
        await autoRetry(async () => expect(await tabResult(tab)).deep.equal([]))
      }
      await page.click('#test-room-send-identity-send')
      await autoRetry(async () => {
        const r = await getResult<{ receipts: Array<{ seq: number; timestamp: number }>; toNoTab: unknown[] }>(
          '#room-result',
        )
        expect(r.receipts).length(2)
        for (const receipt of r.receipts) {
          expect(receipt.seq).greaterThan(0) // its place in that tab's inbox
          expect(receipt.timestamp).greaterThan(0)
        }
        expect(r.toNoTab).deep.equal([]) // a user with no tab in the room
      })
      for (const tab of tabs) {
        // `bye`, sent after `hello`, shows that `hello` came once.
        await autoRetry(async () =>
          expect(await tabResult(tab)).deep.equal([
            { data: 'hello', fromServer: true },
            { data: 'bye', fromServer: true },
          ]),
        )
      }
    } finally {
      await context.close()
      await page.goto('about:blank')
    }
  })
  testRoomScenario<{
    name: string | null
    title: string | null
    hasScore: boolean
    localName: string | null
    localHasScore: boolean
  }>('attributes', 'room: updateMeta merges per key and deletes on undefined', (r) => {
    expect(r.name).toBe('Zoe')
    expect(r.title).toBe('lead')
    expect(r.hasScore).toBe(false) // score removed by `undefined`
    expect(r.localName).toBe('Zoe')
    expect(r.localHasScore).toBe(false)
  })
  testRoomDemand(lane)
  test('room: a member the page keeps works on after the page lets go of the room it joined through and a GC pass runs', async () => {
    await navigate(`${getServerUrl()}/room`)
    await page.click('#test-room-member-keeps-room')
    await autoRetry(async () => {
      expect((await getResult<{ roomId: string }>('#room-result')).roomId).match(/^e2e-member-keeps-room:/)
    })
    const cdp = await newCDPSession()
    await cdp.send('HeapProfiler.collectGarbage')
    await cdp.detach()
    // A room the pass collected closes right after it, so it would have closed by now.
    await sleep(1000)
    await page.click('#test-room-member-keeps-room-check')
    try {
      await autoRetry(async () => {
        expect(await getResult('#room-result')).deep.equal({ published: 'ok', received: ['after-gc'], left: null })
      })
    } finally {
      await page.goto('about:blank')
    }
  })
  test('room: a GC pass after the page lets go of a member and its room makes the member leave and closes the room, a member the page keeps after it left or after Room.close() holds no room open, and a join a rule refuses rejects without an unhandled rejection', async () => {
    await navigate(`${getServerUrl()}/room`)
    await page.click('#test-room-members-let-go')
    await autoRetry(async () => {
      expect((await getResult<{ ready: boolean }>('#room-result')).ready).toBe(true)
    })
    const cdp = await newCDPSession()
    await cdp.send('HeapProfiler.collectGarbage')
    await cdp.detach()
    await sleep(1000)
    await page.click('#test-room-members-let-go-check')
    try {
      await autoRetry(
        async () => {
          expect(await getResult('#room-result')).deep.equal({
            droppedLeaves: ['null'],
            droppedOpen: false,
            leftOpen: false,
            leaverPublish: 'Participant left the room',
            closedLeaves: ['null'],
            rejected: 'blocked join of Banned',
            unhandled: 0,
          })
        },
        { timeout: 20_000 },
      )
    } finally {
      await page.goto('about:blank')
    }
  })
  testRoomScenario<{ received: string[]; existing: string[]; created: string[]; plain: string[] }>(
    'tail',
    'room: Room.get({ tail }) and Room.getOrCreate({ tail }) hold a between-get-and-subscribe message',
    (r) => {
      expect(r.received).toContain('between') // relay started at serialize, buffered until subscribe
      expect(r.existing).toContain('between') // getOrCreate of an existing room
      expect(r.created).toContain('between') // getOrCreate that created the room
      expect(r.plain).deep.equal(['after']) // without a tail, the view gets only what came after its subscribe
    },
  )
  testRoomScenario<{
    joins: string[]
    joinHasTs: boolean
    publish: { name: string; data: unknown; seqOk: boolean } | null
    send: { name: string; to: string; seqOk: boolean } | null
  }>('hooks', 'room: onAfterJoin/Publish/Send fire with authoritative receipts', (r) => {
    expect(r.joins).deep.equal(['A', 'B'])
    expect(r.joinHasTs).toBe(true)
    expect(r.publish).deep.equal({ name: 'A', data: 'hello', seqOk: true })
    expect(r.send).deep.equal({ name: 'A', to: 'B', seqOk: true })
  })
  testRoomScenario<{ xText: string[]; xBin: string[]; all: string[] }>(
    'member-sub',
    'room: a per-member subscription receives only that member',
    (r) => {
      expect(r.all).deep.equal(['x1', 'y1']) // both delivered room-wide (so absence below is meaningful)
      expect(r.xText).deep.equal(['X:x1']) // each with its sender, the member subscribed to
      expect(r.xBin).deep.equal(['X:7'])
    },
  )
  test("room: a member's subscription turned off and on again in one task gets what follows, not the member's retained message again, and holds the room the page read the member from through a GC pass", async () => {
    await navigate(`${getServerUrl()}/room`)
    await page.click('#test-room-member-resub')
    await autoRetry(async () => {
      expect((await getResult<{ ready: boolean }>('#room-result')).ready).toBe(true)
    })
    const cdp = await newCDPSession()
    await cdp.send('HeapProfiler.collectGarbage')
    await cdp.detach()
    // A room the pass collected closes right after it, so it would have closed by now.
    await sleep(1000)
    await page.click('#test-room-member-resub-publish')
    try {
      await autoRetry(async () => {
        expect(await getResult('#room-result')).deep.equal({ first: ['pinned'], second: ['live'] })
      })
    } finally {
      await page.goto('about:blank')
    }
  })
  testRoomScenario<{ received: string[] }>(
    'member-sub-order',
    "room: a member's subscription made right before a publish in the same task gets that publish",
    (r) => {
      expect(r.received).deep.equal(['live', 'end'])
    },
  )
  testRoomScenario<{ firsts: Record<string, string> }>(
    'sub-then-call',
    'room: a page that subscribes to a member or a track, of messages or bytes, gets what the telefunction it calls next publishes there',
    (r) => {
      expect(r.firsts).deep.equal({
        member: 'first',
        track: 'first',
        'member binary': 'first',
        'track binary': 'first',
      })
    },
  )
  testRoomScenario<{ order: string[] }>(
    'retain-budget',
    'room: a retained message read after more than 1 MiB of newer live messages reached its listener is dropped, never delivered after them',
    (r) => {
      expect(r.order).deep.equal([...Array.from({ length: 10 }, (_, i) => `live-${i + 1}`), 'end'])
    },
  )
  testRoomScenario<{ rendered: string[]; saved: string[] }>(
    'chat-history-lost',
    "room: the guide's chat example shows a message sent while the page loads whose save waits until it has loaded",
    (r) => {
      expect(r.saved).deep.equal(['older', 'hello', 'before', 'control'])
      expect(r.rendered).deep.equal(r.saved)
    },
  )
  testRoomScenario<{ rendered: string[]; saved: string[] }>(
    'chat-history-burst',
    'room: chat history shows all 257 messages sent between onJoinChat() and subscribe(), plus later ones',
    (r) => {
      expect(r.saved.length).toBe(259)
      expect(r.rendered).deep.equal([...Array.from({ length: 257 }, (_, n) => `burst-${n + 1}`), 'hello', 'control'])
    },
  )
  testRoomScenario<{ snapshot: unknown; getParticipants: unknown }>(
    'meta-read-only',
    "room: a Map, Set, Date, typed array or nested object a page changes in a participant's meta, read from snapshot(), shows in neither the next snapshot() nor getParticipants()",
    (r) => {
      const unchanged = { role: 'host', seen: ['a'], since: 0, bytes: [1, 2], deep: 1, listed: 1 }
      expect(r).deep.equal({ snapshot: unchanged, getParticipants: unchanged })
    },
  )
  testRoomScenario<{ held: string[] }>(
    'dm-hold',
    'room: a DM sent before listen() is held and flushed on attach',
    (r) => {
      expect(r.held).deep.equal(['early'])
    },
  )
  testRoomScenario<{ senders: (string | null)[]; alice: string; reply: unknown }>(
    'dm-info',
    'room: each listener of a private message gets its own info, for a plain and an acknowledged send',
    (r) => {
      expect(r.senders).deep.equal([r.alice, r.alice])
      expect(r.reply).toBe('ok')
    },
  )
  testRoomScenario<{ mine: string[]; theirs: string[]; selfDelivery: boolean }>(
    'self',
    'room: selfDelivery:false suppresses your own frames locally, not for others',
    (r) => {
      expect(r.selfDelivery).toBe(false)
      expect(r.theirs).deep.equal(['hi'])
      expect(r.mine).deep.equal([])
    },
  )
  testRoomScenario<{ mine: string[]; theirs: string[]; selfDelivery: boolean }>(
    'self-server',
    'room: a co-returned server-side selfDelivery:false member sees no own publish, while a client join on the same room view is delivered',
    (r) => {
      expect(r.selfDelivery).toBe(false)
      expect(r.theirs).deep.equal(['from-me', 'from-notme'])
      expect(r.mine).deep.equal(['from-notme']) // own co-return echo suppressed; client join delivered
    },
  )
  testRoomScenario<{ roomFirst: OwnTrack; meFirst: OwnTrack }>(
    'self-separate',
    "room: selfDelivery: false holds on the page's view of the room when the room and `me` come from two telefunction calls, in either order",
    (r) => {
      expect(r).deep.equal({ roomFirst: othersOnly, meFirst: othersOnly })
    },
  )
  testRoomScenario<OwnTrack>(
    'self-two-connections',
    "room: selfDelivery: false holds on the page's view of the room when `me` comes from a call on another of the page's connections",
    (r) => {
      expect(r).deep.equal(othersOnly)
    },
  )
  testRoomScenario<OwnTrack>(
    'self-returned',
    "room: selfDelivery: false holds on the page's view of the room for what `me` publishes right after a telefunction returned it",
    (r) => {
      expect(r).deep.equal(othersOnly)
    },
  )
  testRoomScenario<{ earlier: string[]; returned: string[]; selfDelivery: boolean }>(
    'self-greeting',
    'room: a message a telefunction publishes as its selfDelivery:false participant before returning it never reaches the room returned with it, and nothing it publishes after the return reaches the page',
    (r) => {
      // A room the page already had open may get the greeting: on one server it does, elsewhere it may arrive too late.
      expect(r.earlier.filter((data) => data !== 'greeting')).deep.equal(['bye'])
      expect(r).deep.include({ returned: ['bye'], selfDelivery: false })
    },
  )
  testRoomScenario<{ heard: string[] }>(
    'self-server-listener',
    "room: a server's room that joined a selfDelivery:false participant doesn't get its messages, before or after a page holds it",
    (r) => {
      expect(r.heard).deep.equal(['other'])
    },
  )
  testRoomScenario<{ leaves: string[]; closes: string[]; isOneError: boolean; isClosed: boolean }>(
    'self-removed',
    "room: removing the page's participant closes the page's view of the room when they came over two of the page's connections, and each listener gets the same error",
    (r) => {
      const removed = 'Abort({"note":{"x":1}})'
      expect(r).deep.equal({
        leaves: [removed, removed],
        closes: [removed, removed],
        isOneError: true,
        isClosed: true,
      })
    },
  )
  testRoomScenario<{
    updates: string[]
    topic: string | null
    expectedIds: string[]
    listed: string[]
    sameId: boolean
    sameCount: number
  }>('reconfig', 'room: Room.setMeta propagates; list and getOrCreate resolve', (r) => {
    expect(r.updates).toContain('updated') // room.onChange fired with the new meta
    expect(r.topic).toBe('updated')
    expect([...r.listed].sort()).deep.equal([...r.expectedIds].sort())
    expect(r.sameId).toBe(true)
    expect(r.sameCount).toBe(1) // ...with exactly its original member preserved
  })
  testRoomScenario<{
    alone: RemovedMe & { pubCause: unknown }
    joined: RemovedMe
    together: RemovedMe
    two: RemovedView
  }>(
    'removed',
    "room: a removed participant's page stops receiving the room, whether the page joined the participant on the room or got it with the room or from another call, and a page holding another participant keeps it",
    (r) => {
      const removed = 'Abort("be nice")'
      // Its participant leaves with the removal, the view closes with it and gets nothing after, and another participant
      // on the view leaves it as a closed view's do, not as removed.
      const closedByRemoval = { text: ['0'], closes: 1, closeCause: removed, isClosed: true, myCause: removed }
      expect(r).deep.equal({
        alone: { ...closedByRemoval, pubCause: 'null' },
        joined: closedByRemoval,
        together: closedByRemoval,
        two: { text: ['still here'], closes: 0, closeCause: null, isClosed: false },
      })
    },
  )
  test('room: a removal by identity closes the room on each tab holding that participant, and a tab that never joined keeps receiving', async () => {
    await navigate(`${getServerUrl()}/room`)
    await page.click('#test-room-removed-identity')
    let roomId = ''
    await autoRetry(async () => {
      roomId = (await getResult<{ roomId: string }>('#room-result')).roomId
      expect(roomId).match(/^e2e-removed-identity:/)
    })
    const context = await present(page.context().browser(), 'the browser').newContext()
    const tabs = [await context.newPage(), await context.newPage()]
    const tabResult = async (tab: (typeof tabs)[number]) =>
      JSON.parse(present(await tab.textContent('#room-result'), 'the result'))
    try {
      for (const tab of tabs) {
        await navigate(`${getServerUrl()}/room?roomId=${encodeURIComponent(roomId)}`, undefined, tab)
        await tab.click('#test-room-removed-identity-held')
        await autoRetry(async () => expect(await tabResult(tab)).deep.equal({ ready: true }))
      }
      await page.click('#test-room-removed-identity-remove')
      await autoRetry(async () => expect(await getResult('#room-result')).deep.equal({ text: ['0'], isClosed: false }))
      for (const tab of tabs) {
        await autoRetry(async () =>
          expect(await tabResult(tab)).deep.equal({
            text: [],
            closes: 1,
            cause: 'Abort("multi-tab")',
            isClosed: true,
          }),
        )
      }
    } finally {
      await context.close()
      await page.goto('about:blank')
    }
  })
  testRoomScenario<{ cause: string | null; count: number; empty: boolean }>(
    'identity',
    'room: removeParticipant({ identity }) kicks; onEmpty fires',
    (r) => {
      expect(r.cause).toBe('Abort("multi-tab")')
      expect(r.count).toBe(0)
      expect(r.empty).toBe(true)
    },
  )
  test('room: a member who leaves, or whose tab closes, leaves once with its cause, and an acknowledged DM to or from it fails at the leave', async () => {
    await navigate(`${getServerUrl()}/room`)
    await page.click('#test-room-leave-causes')
    const { roomId } = await autoRetry(() => getResult<{ roomId: string }>('#room-result'))
    const context = await present(page.context().browser(), 'the browser').newContext()
    const other = await context.newPage()
    await navigate(`${getServerUrl()}/room?roomId=${encodeURIComponent(roomId)}`, undefined, other)
    await other.click('#test-room-join-only')
    await autoRetry(async () => expect(await other.textContent('#room-result')).toBe('"joined"'))
    await context.close()
    await autoRetry(async () => {
      const r = await getResult<{
        recipientLeft: string
        senderLeft: string
        seconds: number
        causes: Array<{ name: unknown; end: string }>
      }>('#room-result')
      expect(r.recipientLeft).toBe('rejected')
      expect(r.senderLeft).toBe('rejected')
      expect(r.seconds).lessThan(10) // not the 60 s acknowledgement timeout
      expect(r.causes).deep.equal([
        { name: 'A', end: 'null' },
        { name: 'B', end: 'null' },
        { name: 'Closer', end: 'NetworkError' },
      ])
    }, CLOSED_TAB_WAIT)
  })
  test("room: an acknowledged DM's sender learns, by its error's code, that the recipient's handler threw, or that its page went away after it got the message", async () => {
    await navigate(`${getServerUrl()}/room`)
    await page.click('#test-room-dm-ack-outcomes')
    const { roomId } = await autoRetry(() => getResult<{ roomId: string }>('#room-result'))
    const browser = page.context().browser()
    if (!browser) throw new Error('The test page has no browser to open a second one in')
    const context = await browser.newContext()
    try {
      const other = await context.newPage()
      await navigate(`${getServerUrl()}/room?roomId=${encodeURIComponent(roomId)}`, undefined, other)
      await other.click('#test-room-dm-ack-recipient')
      await autoRetry(async () => expect(await other.textContent('#room-result')).toBe('"holding"'))
      await other.goto('about:blank')
      await autoRetry(async () => {
        type Outcome = { isRoomError: boolean; code: unknown; message: string; seconds: number }
        const { threw, wentAway } = await getResult<{ threw: Outcome; wentAway: Outcome }>('#room-result')
        expect([threw.isRoomError, wentAway.isRoomError]).deep.equal([true, true])
        expect([threw.code, threw.message]).deep.equal([
          'DM_HANDLER_THREW',
          "The recipient's listen() callback threw: its error is logged where the recipient runs",
        ])
        expect([wentAway.code, wentAway.message]).deep.equal([
          'DM_RECIPIENT_WENT_AWAY',
          'The recipient went away after it got the message, before it replied',
        ])
        expect(wentAway.seconds).lessThan(10) // not the 60 s acknowledgement timeout
      }, CLOSED_TAB_WAIT)
    } finally {
      await context.close()
    }
  })
  for (const kind of ['request', 'publish', 'reply'] as const)
    test(`room: a page that sends a malformed Room ${kind} loses its connection: its member leaves, and the room keeps working for the others`, async () => {
      await navigate(`${getServerUrl()}/room`)
      await page.click('#test-room-malformed')
      const { roomId } = await autoRetry(() => getResult<{ roomId: string }>('#room-result'))
      const context = await present(page.context().browser(), 'the browser').newContext()
      try {
        const other = await context.newPage()
        await navigate(`${getServerUrl()}/room?roomId=${encodeURIComponent(roomId)}`, undefined, other)
        await other.click(`#test-room-malformed-${kind}`)
        await autoRetry(async () => {
          expect(await getResult('#room-result')).deep.equal({
            roomId,
            events: ['join:Witness', 'join:Mallory', 'leave:Mallory:NetworkError'],
            received: ['bye Mallory'],
            // In the `reply` case, Mallory answers this DM malformed.
            dm: 'rejected',
          })
        })
      } finally {
        await context.close()
        await page.goto('about:blank')
      }
    })
  if (lane.canCutWire)
    test("room: another page's member shows when its meta changes and its page drops and comes back, through onChange and its events, and leaves with 'disconnected' once its page never returns", async () => {
      await navigate(`${getServerUrl()}/room`)
      await page.click('#test-room-connection')
      const { roomId } = await autoRetry(() => getResult<{ roomId: string }>('#room-result'))
      const context = await present(page.context().browser(), 'the browser').newContext()
      const other = await context.newPage()
      await navigate(`${getServerUrl()}/room?roomId=${encodeURIComponent(roomId)}`, undefined, other)
      await other.click('#test-room-join-only')
      await autoRetry(async () => expect(await other.textContent('#room-result')).toBe('"joined"'))
      const seen = async () => {
        const { events, closerConnected } = await getResult<{ events: string[]; closerConnected: boolean | null }>(
          '#room-result',
        )
        return { events, closerConnected }
      }
      await autoRetry(async () => expect(await seen()).deep.equal({ events: [], closerConnected: true }))
      await other.click('#test-room-join-only-away')
      await autoRetry(async () => expect(await other.textContent('#room-result')).toBe('"away"'))
      const away = ['change:away:true']
      await autoRetry(async () => expect(await seen()).deep.equal({ events: away, closerConnected: true }))
      await context.setOffline(true)
      await cutWire()
      const dropped = [...away, 'change:away:false', 'disconnect:false']
      await autoRetry(async () => expect(await seen()).deep.equal({ events: dropped, closerConnected: false }))
      await context.setOffline(false)
      const back = [...dropped, 'change:away:true', 'reconnect:true']
      await autoRetry(async () => expect(await seen()).deep.equal({ events: back, closerConnected: true }))
      await context.setOffline(true)
      await cutWire()
      await context.close()
      await autoRetry(async () => {
        expect(await seen()).deep.equal({
          events: [...back, 'change:away:false', 'disconnect:false', 'leave:NetworkError'],
          closerConnected: null,
        })
      }, CLOSED_TAB_WAIT)
    })
  if (lane.canCutWire)
    test("room: in a chat, everyone sees a member whose tab went offline as reconnecting, in the list, the activity, Who's online and that member's profile, and as back once it is; the member sees itself reconnecting at once, in the list and on its own profile, and back at once with no flicker", async () => {
      const chatId = `e2e-chat:${crypto.randomUUID()}`
      const alice = await openChat(chatId, 'Alice', 'join')
      const bob = await openChat(chatId, 'Bob', 'join')
      try {
        await autoRetry(async () =>
          expect(await alice.sees()).deep.equal({ status: 'Connected', members: ['Alice (you)', 'Bob'] }),
        )
        await bob.tab.click('#chat-members button:has-text("Bob (you)")')
        await autoRetry(async () => expect(await bob.tab.textContent('#chat-profile')).toBe('Bob: online'))
        await bob.context.setOffline(true)
        await cutWire()
        await autoRetry(async () => {
          expect(await alice.sees()).deep.equal({
            status: 'Connected',
            members: ['Alice (you)', 'Bob (reconnecting…)'],
          })
          expect(await alice.activity('Bob')).deep.equal(['Bob lost connection'])
          expect(await bob.sees()).deep.equal({
            status: 'Reconnecting…',
            members: ['Alice', 'Bob (you) (reconnecting…)'],
          })
          expect(await bob.activity('Bob')).deep.equal(['Bob lost connection'])
          expect(await bob.tab.textContent('#chat-room-status')).toBe('Reconnecting…')
          expect(await bob.activity('The room')).deep.equal(['The room dropped: false, false'])
          expect(await bob.tab.textContent('#chat-profile')).toBe('Bob: reconnecting…')
        })
        await alice.tab.click('#chat-members button:has-text("Bob")')
        await alice.tab.click('#chat-who')
        await autoRetry(async () => {
          expect(await alice.tab.textContent('#chat-profile')).toBe('Bob: reconnecting…')
          expect(await alice.tab.textContent('#chat-online')).toBe('Alice, Bob (away)')
        })
        await bob.context.setOffline(false)
        await autoRetry(async () => {
          expect(await alice.sees()).deep.equal({ status: 'Connected', members: ['Alice (you)', 'Bob'] })
          expect(await alice.activity('Bob')).deep.equal(['Bob lost connection', 'Bob is connected again'])
          expect(await alice.tab.textContent('#chat-profile')).toBe('Bob: online')
        })
        const bobBack = async () => {
          expect(await bob.sees()).deep.equal({ status: 'Connected', members: ['Alice', 'Bob (you)'] })
          expect(await bob.activity('Bob')).deep.equal(['Bob lost connection', 'Bob is connected again'])
          expect(await bob.tab.textContent('#chat-room-status')).toBe('Connected')
          expect(await bob.activity('The room')).deep.equal([
            'The room dropped: false, false',
            'The room is back: true, true',
          ])
          expect(await bob.tab.textContent('#chat-profile')).toBe('Bob: online')
        }
        await autoRetry(bobBack)
        // The room's own record of Bob's drop and return reaches his tab as it comes back, and changes nothing he sees.
        await sleep(1_000)
        await bobBack()
        await alice.tab.click('#chat-who')
        await autoRetry(async () => expect(await alice.tab.textContent('#chat-online')).toBe('Alice, Bob'))
      } finally {
        await alice.context.close()
        await bob.context.close()
      }
    })
  if (lane.canCutWire)
    test("room: in a members-only chat, a member whose tab goes offline while the membership service decides is shown reconnecting once admitted, and back once its tab is, and its tab then shows the member's own renames", async () => {
      const chatId = `e2e-chat:${crypto.randomUUID()}`
      const alice = await openChat(chatId, 'Alice', 'join')
      const context = await present(page.context().browser(), 'the browser').newContext()
      const tab = await context.newPage()
      try {
        await navigate(`${getServerUrl()}/room?chat=${encodeURIComponent(chatId)}&as=Bob`, undefined, tab)
        await tab.click('#chat-join-member')
        const lookup = `chatMember_${chatId}_Bob`
        await autoRetry(async () => expect((await serverState())[lookup]).toBe('asked'))
        await context.setOffline(true)
        await cutWire()
        await runServerAction(lookup)
        await autoRetry(async () =>
          expect(await alice.sees()).deep.equal({
            status: 'Connected',
            members: ['Alice (you)', 'Bob (reconnecting…)'],
          }),
        )
        await alice.tab.click('#chat-who')
        await autoRetry(async () => expect(await alice.tab.textContent('#chat-online')).toBe('Alice, Bob (away)'))
        await context.setOffline(false)
        await autoRetry(async () =>
          expect(await alice.sees()).deep.equal({ status: 'Connected', members: ['Alice (you)', 'Bob'] }),
        )
        // Bob's join ends only now: his tab heard, while he was joining, that he started disconnected and came back.
        await runServerAction(`chatWelcome_${chatId}_Bob`)
        await autoRetry(async () => {
          expect(await tab.textContent('#chat-status')).toBe('Connected')
          expect(await tab.locator('#chat-members li').allTextContents()).deep.equal(['Alice', 'Bob (you)'])
        })
        await alice.tab.click('#chat-who')
        await autoRetry(async () => expect(await alice.tab.textContent('#chat-online')).toBe('Alice, Bob'))
        await tab.click('#chat-rename')
        await autoRetry(async () => {
          expect(await tab.textContent('#chat-rename')).toBe('Bob!')
          expect(await alice.sees()).deep.equal({ status: 'Connected', members: ['Alice (you)', 'Bob!'] })
        })
      } finally {
        await alice.context.close()
        await context.close()
      }
    })
  if (lane.canCutWire)
    test("room: in a chat, the server announces when a signed-in member's tab goes offline and comes back, and someone watching unseen drops without anyone seeing it; the signed-in member sees itself reconnecting, in the list and on its own profile", async () => {
      const chatId = `e2e-chat:${crypto.randomUUID()}`
      const alice = await openChat(chatId, 'Alice', 'join')
      const carol = await openChat(chatId, 'Carol', 'sign-in')
      const viewer = await openChat(chatId, 'Dan', 'watch')
      try {
        const aliceSees = async () => ({
          count: await alice.tab.textContent('#chat-count'),
          members: (await alice.sees()).members,
          carol: (await alice.activity('Carol')).sort(),
          viewer: [...(await alice.activity('Viewer')), ...(await alice.activity('Dan'))],
        })
        await autoRetry(async () =>
          expect(await aliceSees()).deep.equal({
            count: '2 in the chat',
            members: ['Alice (you)', 'Carol'],
            carol: [],
            viewer: [],
          }),
        )
        await carol.tab.click('#chat-members button:has-text("Carol (you)")')
        await autoRetry(async () => expect(await carol.tab.textContent('#chat-profile')).toBe('Carol: online'))
        await carol.context.setOffline(true)
        await viewer.context.setOffline(true)
        await cutWire()
        await autoRetry(async () => {
          expect(await aliceSees()).deep.equal({
            count: '2 in the chat',
            members: ['Alice (you)', 'Carol (reconnecting…)'],
            carol: ['Carol lost connection', 'Carol went away'],
            viewer: [],
          })
          expect(await carol.sees()).deep.equal({
            status: 'Reconnecting…',
            members: ['Alice', 'Carol (you) (reconnecting…)'],
          })
          expect(await carol.tab.textContent('#chat-profile')).toBe('Carol: reconnecting…')
          expect((await viewer.sees()).status).toBe('Reconnecting…')
        })
        await carol.context.setOffline(false)
        await viewer.context.setOffline(false)
        await autoRetry(async () => {
          expect(await aliceSees()).deep.equal({
            count: '2 in the chat',
            members: ['Alice (you)', 'Carol'],
            carol: ['Carol is back', 'Carol is connected again', 'Carol lost connection', 'Carol went away'],
            viewer: [],
          })
          expect(await carol.sees()).deep.equal({ status: 'Connected', members: ['Alice', 'Carol (you)'] })
          expect(await carol.tab.textContent('#chat-profile')).toBe('Carol: online')
          expect((await viewer.sees()).status).toBe('Connected')
        })
      } finally {
        await alice.context.close()
        await carol.context.close()
        await viewer.context.close()
      }
    })
  test('room: a join whose tab closes while its rule waits leaves no member behind', async () => {
    await navigate(`${getServerUrl()}/room`)
    await page.click('#test-room-join-races')
    const { roomId } = await autoRetry(() => getResult<{ roomId: string }>('#room-result'), { timeout: 10_000 })
    const context = await present(page.context().browser(), 'the browser').newContext()
    const other = await context.newPage()
    await navigate(`${getServerUrl()}/room?roomId=${encodeURIComponent(roomId)}`, undefined, other)
    await other.click('#test-room-join-slowly')
    await autoRetry(async () => expect(await getResult('#room-result')).deep.include({ closerJoining: true }))
    await context.close()
    await autoRetry(async () => {
      const r = await getResult<{
        events: string[]
        count: number
        serverCount: number
        settled: boolean
      }>('#room-result')
      expect(r).deep.include({ settled: true, count: 0, serverCount: 0 })
      // Shown joining at most once, then leaving once.
      expect(r.events).to.be.deep.oneOf([[], ['join:Closer', 'leave:Closer:NetworkError']])
    }, CLOSED_TAB_WAIT)
  })
  test('room: a room nothing holds closes by itself, departureTimeout after its last member left or emptyTimeout after it was created, while the page it was returned to holds it open until that page closes, and Infinity never closes', async () => {
    await navigate(`${getServerUrl()}/room`)
    await page.click('#test-room-self-close')
    const { base } = await autoRetry(() => getResult<{ base: string }>('#room-result'), { timeout: 10_000 })
    const context = await present(page.context().browser(), 'the browser').newContext()
    const other = await context.newPage()
    await navigate(`${getServerUrl()}/room?roomId=${encodeURIComponent(`${base}:held`)}`, undefined, other)
    await other.click('#test-room-hold-room')
    await autoRetry(async () => expect(await other.textContent('#room-result')).toBe('"holding"'))
    await autoRetry(
      async () => {
        expect(await getResult('#room-result')).deep.equal({
          base,
          open: { empty: false, departed: false, held: true, never: true },
          outlived: true,
        })
      },
      { timeout: 15_000 },
    )
    await context.close()
    await page.click('#test-room-self-close-released')
    await autoRetry(
      async () => expect(await getResult('#room-result')).deep.equal({ heldOpen: false }),
      CLOSED_TAB_WAIT,
    )
  })
  testRoomScenario<{ calls: string[] }>(
    'listeners',
    'room: a callback registered twice is called once per registration, in registration order, and each unlisten removes only its own',
    (r) => {
      expect(r.calls).deep.equal(['a', 'b', 'a', 'b', 'a', 'b'])
    },
  )
  testRoomScenario<{
    text: string[]
    frames: Array<[string, number, string]>
    later: string[]
    server: { text: string[]; frames: number[]; lossy: number[] }
  }>(
    'retain-late',
    'room: a late subscriber, on the page or the server, gets each retained message once before the live ones, and none of a member who left',
    (r) => {
      expect(r.text).deep.equal(['pinned', 'live', 'live-2'])
      expect(r.frames).deep.equal([
        ['cam', 1, 'A'],
        ['cam', 4, 'A'],
      ])
      expect(r.later).deep.equal(['live-2'])
      expect(r.server).deep.equal({ text: ['pinned', 'live', 'live-2'], frames: [1, 4], lossy: [] })
    },
  )
  testRoomScenario<{ frames: Array<[string, number, unknown]>; server: Array<[number, unknown]> }>(
    'retain-leave',
    "room: a member who leaves while a late subscriber's replay holds its live frames has none of them delivered after its leave, on the page or the server, and another member's held frames still arrive",
    (r) => {
      expect(r.frames).deep.equal([
        ['cam', 5, 'B'],
        ['cam', 9, 'B'],
      ])
      expect(r.server).deep.equal([
        [5, 'B'],
        [9, 'B'],
      ])
    },
  )
  testRoomScenario<{
    events: string[]
    handedEvents: string[]
    memberEvents: string[]
    counts: number[]
    empty: boolean
    alone: { cause: string | null; closed: boolean }
  }>(
    'hidden',
    'room: a hidden member is not counted, its meta and leave reach only the page handed it, and it holds no room open',
    (r) => {
      expect(r.counts).deep.equal([1, 1])
      expect(r.events).deep.equal(['join:P', 'leave:P', 'join:Q'])
      expect(r.handedEvents.filter((e) => e.includes('Bot'))).deep.equal([])
      expect(r.memberEvents).deep.equal(['change:Bot2:true', 'change:Bot2:false', 'leave:null'])
      expect(r.empty).toBe(true)
      expect(r.alone).deep.equal({ cause: 'null', closed: true })
    },
  )
  testRoomScenario<{ rejected: Record<string, unknown>; replaced: Record<string, unknown>; told: string[] }>(
    'unique-join',
    "room: joins at once with one identity: with `unique: 'reject'` one joins, both rooms list it, and the identity is free once it left; with `unique: 'replace'` one stays, the others were replaced, and the room was never empty",
    (r) => {
      expect(r.rejected).deep.equal({ others: 0, listed: [[true], [true]], beside: null, isFreeAgain: true })
      const replaced = 'Abort("replaced")'
      const told = ['join', 'leave', 'join', 'leave', 'join']
      expect(r.replaced).deep.equal({ listed: 1, isATab: true, causes: [replaced, replaced], told })
      expect(r.told).deep.equal(told)
    },
  )
  testRoomScenario<Record<string, unknown>>(
    'host',
    'room: `Room.host()` runs a host once at a time: a page plays with the same host across its runs, from what the last one saved; one that failed to start is tried again',
    (r) => {
      expect(r).deep.equal({
        isSame: true,
        answers: [{ run: 1, score: 1 }, 'refused', { run: 2, score: 2 }, { run: 4, score: 3 }],
        handedOver: { runs: 1, cleanups: 1, refused: true, bots: 0 },
        isHostListed: true,
      })
      expectLog('game-bug: a run that fails')
    },
  )
  testRoomScenario<{ names: string[]; count: number; causes: string[]; listed: boolean[] }>(
    'departed-returned',
    'room: a member returned after it left, held across an await, from an older snapshot or hidden, has left on the page too',
    (r) => {
      expect(r).deep.equal({
        names: [],
        count: 0,
        causes: ['RoomError', 'RoomError', 'RoomError'],
        listed: [false, false, false],
      })
    },
  )
  test('room: React reads a room through useSyncExternalStore with its methods as they are, connected from the start; a member returned with a closed room has left', async () => {
    await navigate(`${getServerUrl()}/room`)
    await page.click('#test-room-proxy')
    await autoRetry(async () => {
      const r = await getResult<{
        sameMethods: boolean
        connected: boolean[]
        detachedCount: number
        causes: string[]
        closedIsClosed: boolean
      }>('#room-result')
      expect(r.sameMethods).toBe(true)
      expect(r.connected).deep.equal([true, true, true])
      expect(r.detachedCount).greaterThanOrEqual(1)
      expect(r.causes).deep.equal(['null'])
      expect(r.closedIsClosed).toBe(true)
      expect(await page.textContent('#room-live-count')).toBe('2')
    })
  })
  test('room: a listener that fails or a RoomError that escapes app code is reported as a bug, and an un-awaited write that fails leaves no unhandled rejection', async () => {
    await navigate(`${getServerUrl()}/room`)
    const consoleErrors: string[] = []
    const onConsole = (msg: { type(): string; text(): string }) => {
      if (msg.type() === 'error') consoleErrors.push(msg.text())
    }
    const pageErrors: string[] = []
    const onPageError = (err: Error) => void pageErrors.push(err.message)
    page.on('console', onConsole)
    page.on('pageerror', onPageError)
    try {
      await page.click('#test-room-errors')
      await autoRetry(async () => {
        const r = await getResult<{
          awaited: string | null
          server: { reported: string[]; unhandled: number; awaited: string | null }
        }>('#room-result')
        expect(r.awaited).toBe('Participant left the room')
        expect(r.server).deep.equal({
          reported: [
            'room-listener-bug: Participant left the room',
            'room-listener-bug: async listen',
            'room-listener-bug: async onJoin',
            'room-listener-bug: async onJoin',
            'room-listener-bug: async onJoin',
          ],
          unhandled: 0,
          awaited: 'Participant left the room',
        })
        const reported = consoleErrors.filter((text) => text.includes('room-listener-bug'))
        expect(reported.map((text) => text.split('\n')[0])).deep.equal([
          '[telefunc:room-error] Error: room-listener-bug: async subscribe',
        ])
        expect(pageErrors).deep.equal([])
      })
    } finally {
      page.off('console', onConsole)
      page.off('pageerror', onPageError)
    }
  })
  testRoomScenario<{
    inOrder: number
    defaultTrack: number[]
    demand: Array<[string, boolean]>
    wanted: number
    manyWanted: number
    pubOwn: Array<[string, boolean]>
    otherOwn: Array<[string, boolean]>
    tooMany: string | null
  }>(
    'tracks',
    "room: each of 1,000 named tracks reaches its subscriber in order, me.demand follows the wants, and a selfDelivery:false member's own side is no demand",
    (r) => {
      expect(r.inOrder).toBe(1_000)
      expect(r.defaultTrack).deep.equal([7])
      // The room tells each track's demand on its own, in no set order between tracks.
      const named = r.demand.filter(([track]) => track !== 'main')
      expect(named.slice(0, 2)).to.have.deep.members([
        ['t0', true],
        ['t999', true],
      ])
      expect(named.slice(2)).deep.equal([['t0', false]])
      expect(r.demand.filter(([track]) => track === 'main')).deep.equal([['main', true]])
      expect(r.wanted).toBe(1_002)
      expect(r.manyWanted).toBe(4_096)
      expect(r.pubOwn).deep.equal([['own', true]])
      expect(r.otherOwn).deep.equal([])
      expect(r.tooMany).include('[Wrong Usage] Too many binary tracks subscribed on one room (4096 max)')
    },
    async () => {
      // The page still answers once it holds 5,097 tracks' demand: t1 to t999, `main`, `own` and `many`'s 4,096.
      expect(await page.evaluate(() => document.readyState)).toBe('complete')
    },
  )
  if (lane.canCutWire)
    test('room: a page back from offline gets what its room sent meanwhile, in order, and the leaves, kick and close that happened while it was away, with their causes', async () => {
      await navigate(`${getServerUrl()}/room`)
      await page.click('#test-room-away')
      let roomId = ''
      await autoRetry(async () => {
        roomId = (await getResult<{ roomId: string }>('#room-result')).roomId
        expect(roomId).match(/^e2e-away:/)
      })
      await page.context().setOffline(true)
      await cutWire()
      await runServerAction(`roomAway_${roomId}`)
      await autoRetry(async () => {
        expect((await serverState())[`roomAway_${roomId}`]).toBe('done')
      })
      await page.context().setOffline(false)
      await autoRetry(async () => {
        expect(await getResult('#room-result')).deep.equal({
          roomId,
          messages: ['m1', 'm2', 'm3'],
          leaves: ['Gone:null', 'Me:Abort("while-away")'],
          topic: 'while-away',
          myCause: 'Abort("while-away")',
          closed: true,
        })
      })
    })
  if (lane.canCutWire)
    test("room: a page back from offline, twice, gets its room's meta each time, as an attach sends it again", async () => {
      await navigate(`${getServerUrl()}/room`)
      await page.click('#test-room-meta-away')
      let roomId = ''
      await autoRetry(async () => {
        roomId = (await getResult<{ roomId: string }>('#room-result')).roomId
        expect(roomId).match(/^e2e-meta-away:/)
      })
      for (const absence of [1, 2]) {
        await page.context().setOffline(true)
        await cutWire()
        await runServerAction(`roomMetaAway_${roomId}`)
        await autoRetry(async () => {
          expect((await serverState())[`roomMetaAway_${roomId}`]).toBe(`done-${absence}`)
        })
        await page.context().setOffline(false)
        await autoRetry(async () => {
          expect(await getResult('#room-result')).deep.equal({ roomId, topic: `away-${absence}`, filler: `${absence}` })
        })
      }
    })
  test("room: on a 1 Mbit/s link, a page gets 640 KB of its room's messages and publishes 640 KB without reconnecting", async () => {
    const proxy = await startFaultyLink(getServerUrl())
    let sseStreams = 0
    const onResponse = (response: Response) => {
      if (response.headers()['content-type']?.startsWith('text/event-stream')) sseStreams++
    }
    let webSockets = 0
    const onWebSocket = (ws: WebSocket) => {
      if (ws.url().includes('/_telefunc')) webSockets++
    }
    try {
      await navigate(`${proxy.url}/room`)
      page.on('response', onResponse)
      page.on('websocket', onWebSocket)
      // 1 Mbit/s each way.
      proxy.pace({ downBytesPerSecond: 125_000, upBytesPerSecond: 125_000, queueBytes: 64 * 1024 })
      await page.click('#test-room-slow-link')
      await autoRetry(
        async () => {
          expect(await getResult('#room-result')).deep.equal({
            received: Array.from({ length: 40 }, (_, n) => n),
            watched: 80,
          })
        },
        { timeout: 40_000 },
      )
      // `['sse', 'ws']` starts on SSE and upgrades to a WebSocket.
      const { transports } = lane
      expect({ sseStreams, webSockets }).deep.equal({
        sseStreams: transports.includes('sse') ? 1 : 0,
        webSockets: transports.includes('ws') ? 1 : 0,
      })
    } finally {
      page.off('response', onResponse)
      page.off('websocket', onWebSocket)
      // The page leaves before the proxy closes, which would cut its connections.
      await page.goto('about:blank')
      await proxy.close()
    }
  })
  test('room: the server lets go of a view whose listeners are gone, a member that left and the listeners on it, and a closed room and its members', async () => {
    await navigate(`${getServerUrl()}/room`)
    await page.click('#test-room-release')
    let roomId = ''
    await autoRetry(async () => {
      roomId = (await getResult<{ roomId: string }>('#room-result')).roomId
      expect(roomId).match(/^e2e-release:/)
    })
    await autoRetry(
      async () => {
        await forceServerGc(lane)
        await runServerAction(`roomRelease_${roomId}`)
        expect((await serverState())[`roomRelease_${roomId}`]).toBe(
          'view:released,left:released,closed:released,member:released',
        )
      },
      { timeout: 10_000 },
    )
  })
  testRoomScenario<{ received: string[]; kept: string[] }>(
    'tail-order',
    'room: a tail hands its first subscriber held messages in order, server messages too, and all 300 sent at once',
    (r) => {
      expect(r.received).deep.equal(['a', 'system', 'b'])
      expect(r.kept).deep.equal(Array.from({ length: 300 }, (_, i) => `n${i}`))
    },
  )
  if (lane.canCutWire)
    test('room: a join completed while its page is away applies before the reply, and the member publishes immediately', async () => {
      await navigate(`${getServerUrl()}/room`)
      await page.click('#test-room-join-across-reconnect')
      const { roomId } = await autoRetry(() => getResult<{ roomId: string }>('#room-result'))
      const action = `finishJoin_${roomId}`
      await autoRetry(async () => expect((await serverState())[action]).toBe('waiting'))
      await page.context().setOffline(true)
      try {
        await cutWire()
        await runServerAction(action)
      } finally {
        await page.context().setOffline(false)
      }
      await autoRetry(async () => {
        expect(await getResult('#room-result')).deep.equal({
          roomId,
          path: ['join:Ada', 'answer:Ada'],
          bytes: [7, 8],
        })
      })
    })

  if (lane.canCutWire)
    test('room: a page that reconnects while its join is pending gets the leave, with its cause, of a member removed while it was away', async () => {
      await navigate(`${getServerUrl()}/room`)
      await page.click('#test-room-away-join')
      let roomId = ''
      await autoRetry(async () => {
        roomId = (await getResult<{ roomId: string }>('#room-result')).roomId
        expect(roomId).match(/^e2e-away-join:/)
      })
      await page.context().setOffline(true)
      await cutWire()
      await page.click('#test-room-away-join-now')
      await runServerAction(`roomLeaveWhileJoining_${roomId}`)
      await autoRetry(async () => {
        expect((await serverState())[`roomLeaveWhileJoining_${roomId}`]).toBe('done')
      })
      await page.context().setOffline(false)
      await autoRetry(async () => {
        expect(await getResult('#room-result')).deep.equal({
          roomId,
          joined: true,
          leaves: [['Other', 'Abort("while-joining")']],
          count: 1,
        })
      })
    })
}

/** Who receives a participant's tracks: `me.demand`, and the `onChange` it is read on. */
function testRoomDemand(lane: LaneView) {
  testRoomScenario<{ cam: boolean[] }>(
    'demand',
    'room: a track is in me.demand while a subscriber receives it, and leaves it when the subscriber stops',
    (r) => {
      expect(r.cam).toContain(true) // a viewer arrived (the track is watched)
      expect(r.cam[r.cam.length - 1]).toBe(false) // ...and left again, back to unwatched
    },
  )
  testRoomScenario<Record<'docsPage' | 'twoOnOnePage' | 'nameless' | 'hidden' | 'oneTask', NamedDemand[][]>>(
    'watchers',
    "room: me.demand lists the people at each page that receives a track and counts them: `me` beside the page's watching view, two people on one page, one for a page with nobody to name, a hidden one never named; synchronous changes call onChange once",
    (r) => {
      expect(r.docsPage.at(-1)).deep.equal([cam(['Me'], 1)])
      expect(r.twoOnOnePage.at(-1)).deep.equal([cam(['Ann', 'Bob'], 2)])
      expect(r.nameless.at(-1)).deep.equal([cam([], 1)])
      expect(r.hidden.flat().flatMap(({ watchers }) => watchers)).deep.equal([])
      expect(r.hidden.at(-1)).deep.equal([cam([], 1)])
      // Two tracks a server-side room started receiving in one task: each is told once its lane delivers, and on Redis the
      // two lanes can deliver in two tasks, the first track then told alone first.
      const mic = { track: 'mic', watchers: [], watcherCount: 1 }
      expect(r.oneTask.at(-1)).deep.equal([cam([], 1), mic])
      expect([[], [[cam([], 1)]], [[mic]]]).deep.include(r.oneTask.slice(0, -1))
    },
  )
  testRoomScenario<{ reads: NamedDemand[][]; sameList: boolean; sameEntry: boolean; tracks: NamedDemand[] }>(
    'watchers-on-page',
    "room: a page's me.demand names the people at a server-side room that receives its track, counts a room with nobody to name, and keeps its array and entries while they don't change",
    (r) => {
      expect(r.reads).deep.include([cam(['Sam', 'Tia'], 2)])
      expect(r.reads).deep.include([cam(['Sam', 'Tia'], 3)])
      expect(r.sameList).toBe(true) // a meta change called onChange, and demand stayed the same array
      expect(r.sameEntry).toBe(true) // `mic` came, and the `cam` entry stayed the same object
      expect(r.tracks).deep.equal([cam(['Sam', 'Tia'], 3), { track: 'mic', watchers: [], watcherCount: 1 }])
    },
  )
  testRoomScenario<{ reads: NamedDemand[][]; watcherPresence: unknown[] }>(
    'watchers-alone',
    'room: a `me` a server returned alone, with no room of it on the page, names and follows who receives its track',
    (r) => {
      expect(r.reads).deep.include([cam(['Sam'], 1)])
      expect(r.watcherPresence).deep.equal([null, { x: 23 }, { x: 24 }, { x: 25 }])
      expect(r.reads).deep.include([cam(['Samuel'], 1)])
      expect(r.reads.at(-1)).deep.equal([cam([], 1)]) // the server room still receives it, with nobody to name
    },
  )
  testRoomScenario<{
    onePageOnBoth: number
    twoPagesOnOneEach: number
    third: { watchers: string[]; watcherCount: number }
  }>(
    'watchers-union',
    'room: watchersOf() counts a page with nobody to name once over the tracks it receives, and a person beside the pages',
    (r) => {
      expect(r.onePageOnBoth).toBe(1)
      expect(r.twoPagesOnOneEach).toBe(2)
      expect(r.third).deep.equal({ watchers: ['Sam'], watcherCount: 3 })
    },
  )
  testRoomScenario<Record<'left' | 'removed', { watchers: number; watcherCount: number; demand: number }>>(
    'watchers-left',
    'room: watchersOf() counts nobody for a participant that left or was removed, as its me.demand lists nothing',
    (r) => {
      const none = { watchers: 0, watcherCount: 0, demand: 0 }
      expect(r).deep.equal({ left: none, removed: none })
    },
  )
  test("room: a view that watches beside the page's `me` while the page's connection upgrades to a WebSocket shows its publisher `me` throughout, never a watcher it can't name", async () => {
    const { transports } = lane
    if (!transports.includes('sse') || !transports.includes('ws')) return
    const context = await present(page.context().browser(), 'the browser').newContext()
    try {
      // The page's WebSocket opens once the page watches: the upgrade then moves a watching page.
      const { promise: watching, resolve: watched } = Promise.withResolvers<void>()
      await context.routeWebSocket(/\/_telefunc/, async (ws) => {
        await watching
        ws.connectToServer()
      })
      const tab = await context.newPage()
      let upgradedFrames = 0
      tab.on('websocket', (ws) => ws.on('framereceived', () => upgradedFrames++))
      await navigate(`${getServerUrl()}/room`, undefined, tab)
      await tab.click('#test-room-watchers-upgrade')
      await autoRetry(async () =>
        expect(JSON.parse(present(await tab.textContent('#room-result'), 'the result'))).deep.equal({ watching: true }),
      )
      watched()
      await autoRetry(() => expect(upgradedFrames).greaterThan(0))
      // The upgrade's join, and the planning pass after it, had their chance to tell the publisher a new page.
      await sleep(1000)
      await tab.click('#test-room-watchers-upgrade-check')
      await autoRetry(async () => {
        const reads = listOf(fieldOf(JSON.parse(present(await tab.textContent('#room-result'), 'the result')), 'reads'))
        expect(reads.length).greaterThan(0)
        for (const read of reads) expect(read).deep.equal([cam(['Me'], 1)])
      })
    } finally {
      await context.close()
    }
  })
  test("room: selfDelivery: false holds on the page's view of the room from another call after the page's connection upgrades to a WebSocket", async () => {
    const { transports } = lane
    if (!transports.includes('sse') || !transports.includes('ws')) return
    const context = await present(page.context().browser(), 'the browser').newContext()
    try {
      // The page's WebSocket opens once `me` and the room are on the page: the upgrade then moves both.
      const { promise: ready, resolve: release } = Promise.withResolvers<void>()
      await context.routeWebSocket(/\/_telefunc/, async (ws) => {
        await ready
        ws.connectToServer()
      })
      const tab = await context.newPage()
      let upgradedFrames = 0
      tab.on('websocket', (ws) => ws.on('framereceived', () => upgradedFrames++))
      await navigate(`${getServerUrl()}/room`, undefined, tab)
      await tab.click('#test-room-self-upgrade')
      await autoRetry(async () =>
        expect(JSON.parse(present(await tab.textContent('#room-result'), 'the result'))).deep.equal({ ready: true }),
      )
      release()
      await autoRetry(() => expect(upgradedFrames).greaterThan(0))
      // The upgrade's reconcile had its chance to move every end of the page.
      await sleep(1000)
      await tab.click('#test-room-self-upgrade-publish')
      await autoRetry(async () =>
        expect(JSON.parse(present(await tab.textContent('#room-result'), 'the result'))).deep.equal(othersOnly),
      )
    } finally {
      await context.close()
    }
  })
  testRoomScenario<{ changes: number; changed: boolean }>(
    'change-once',
    'room: synchronous changes call room.onChange once, and me.onChange works unbound',
    (r) => {
      expect(r).deep.equal({ changes: 1, changed: true })
    },
  )
}

function testRoomMalformedAnswer() {
  test('room: a malformed meta reply rejects its write and later valid notices still apply', async () => {
    const context = await present(page.context().browser(), 'the browser').newContext()
    try {
      const target = await context.newPage()
      let changed = 0
      await target.routeWebSocket(/\/_telefunc/, (socket) => {
        const server = socket.connectToServer()
        server.onMessage((message) => {
          if (typeof message === 'string' || message[0] !== TAG.ACK_RES || !message.includes('malformed-meta-marker')) {
            return socket.send(message)
          }
          const frame = Buffer.from(message)
          const seq = frame.indexOf('"seq":')
          if (seq === -1) throw new Error('The Room meta acknowledgement had no sequence')
          frame.write('"bad":', seq)
          changed++
          socket.send(frame)
        })
      })
      await navigate(`${getServerUrl()}/room`, undefined, target)
      await target.click('#test-room-malformed-answer')
      await autoRetry(async () => {
        const raw = await target.textContent('#room-result')
        expect(JSON.parse(present(raw, 'the Room result'))).deep.equal({
          rejected: true,
          meta: 'Recovered',
          subsequentJoin: 'After',
        })
      })
      expect(changed).toBe(1)
    } finally {
      await context.close()
    }
  })
}

function testRoomListenerContext() {
  test("Room and Broadcast listeners withhold both requests' context", async () => {
    const call = async (name: string, user: string, args: unknown[] = []) => {
      const response = await page.request.post(`${getServerUrl()}/_telefunc?wire=9`, {
        headers: { 'x-telefunc-request': 'txt', 'x-test-user': user },
        data: { file: '/pages/room/Room.telefunc.ts', name, args },
      })
      expect(response.status()).toBe(200)
      return (await response.json()).ret
    }
    const id = await call('onListenAsUser', 'Alice')
    const result = await call('onPublishAsOtherUser', 'Bob', [id])
    expect(result).deep.include({
      subscriber: 'Alice',
      publisher: 'Bob',
      roomMessages: ['withheld'],
      dm: 'withheld',
      broadcastMessages: [
        ['withheld', 'withheld'],
        ['withheld', 'withheld'],
      ],
      publisherMark: null,
    })
    expect(result.scopedMarks).deep.equal([
      [null, 1],
      [null, 2],
    ])
  })
}

/** Tests that need the failing backend (failing-backend.ts), which a server without Redis installs. */
function testRoomFailingBackend(lane: LaneView) {
  testRoomListenerContext()

  test('room: a memory-backed join retains metadata larger than a Redis row', async () => {
    const response = await page.request.post(`${getServerUrl()}/_telefunc?wire=9`, {
      headers: { 'x-telefunc-request': 'txt' },
      data: { file: '/pages/room/Room.telefunc.ts', name: 'onLargeMemoryJoin', args: [] },
    })
    expect(response.status()).toBe(200)
    expect(await response.json()).deep.equal({ ret: { joined: true, keptMeta: true } })
  })

  test('room: a store write that fails once heals: a failed leave can be retried, a failed join leaves no member, a leave whose event and reply are lost ends once with null, a DM whose handoff is lost rejects its send, and a lane the store drops delivers again', async () => {
    await navigate(`${getServerUrl()}/room`)
    await page.click('#test-room-hiccups')
    await autoRetry(async () => {
      expect(await getResult('#room-result')).deep.equal({
        leave: {
          firstLeave: 'Internal Server Error — see server logs',
          publishAfter: 'ok',
          secondLeave: 'ok',
          leaves: ['Me:null'],
          count: 0,
        },
        join: { firstJoin: 'Internal Server Error — see server logs', count: 1, listed: ['Second'] },
        lost: {
          leave: 'Internal Server Error — see server logs',
          leaves: ['Leaver:null'],
          dm: "Message may not be delivered: its handoff to the recipient failed, and it isn't sent again",
          dms: ['after'],
        },
        lane: { dropped: true, got: ['before', 'after'] },
      })
    })
  })
  test("room: a member whose page's connection dropped leaves the room though the store fails its eviction once, and the failure is reported", async () => {
    await navigate(`${getServerUrl()}/room`)
    await page.click('#test-room-hiccups-departed')
    const { roomId } = await autoRetry(() => getResult<{ roomId: string }>('#room-result'))
    const context = await present(page.context().browser(), 'the browser').newContext()
    try {
      const other = await context.newPage()
      await navigate(`${getServerUrl()}/room?roomId=${encodeURIComponent(roomId)}`, undefined, other)
      await other.click('#test-room-malformed-request')
      await autoRetry(async () => {
        expect(await getResult('#room-result')).deep.equal({
          roomId,
          events: ['join:Mallory', 'leave:Mallory:NetworkError'],
        })
        expectLog('failing-backend: runOperation failed')
      })
    } finally {
      await context.close()
      await page.goto('about:blank')
    }
  })
}

/** Waits out the 60 s acknowledgement timeout: one lane runs it. */
function testRoomAckTimeout() {
  test('room: an acknowledged DM its recipient never answers rejects at the 60 s acknowledgement timeout', async () => {
    await navigate(`${getServerUrl()}/room`)
    await page.click('#test-room-ack-timeout')
    await autoRetry(
      async () => {
        const r = await getResult<{ error: string | null; seconds: number }>('#room-result')
        expect(r.error).toBe('rejected')
        expect(r.seconds).within(59, 65)
      },
      { timeout: 75_000 },
    )
  })
}

/** Runs in a lane whose server has the smallest `maxMemory`, 2 MiB. */
function testRoomSmallMemory(lane: LaneView) {
  if (lane.canCutWire)
    test('room: a page offline while its room sent it more than maxMemory holds is let go at its reconnect: its view closes and its member leaves, with no gap delivered', async () => {
      await navigate(`${getServerUrl()}/room`)
      await page.click('#test-room-overflow')
      let roomId = ''
      await autoRetry(async () => {
        roomId = (await getResult<{ roomId: string }>('#room-result')).roomId
        expect(roomId).match(/^e2e-overflow:/)
      })
      await page.context().setOffline(true)
      await cutWire()
      await runServerAction(`roomOverflow_${roomId}`)
      await autoRetry(async () => {
        expect((await serverState())[`roomOverflow_${roomId}`]).toBe('done')
      })
      await page.context().setOffline(false)
      await autoRetry(async () => {
        expect(await getResult('#room-result')).deep.equal({
          roomId,
          seen: ['before'],
          myCause: 'ChannelOverflowError',
          closed: true,
          isClosed: true,
          leaves: ['Me:NetworkError'],
        })
      })
    })
  if (lane.canCutWire)
    test('room: a page offline while its server-joined participant was sent more than maxMemory holds is let go at its reconnect: its participant leaves, with no gap delivered', async () => {
      await navigate(`${getServerUrl()}/room`)
      await page.click('#test-room-participant-overflow')
      let roomId = ''
      await autoRetry(async () => {
        roomId = (await getResult<{ roomId: string }>('#room-result')).roomId
        expect(roomId).match(/^e2e-participant-overflow:/)
      })
      await page.context().setOffline(true)
      await cutWire()
      await runServerAction(`participantOverflow_${roomId}`)
      await autoRetry(async () => {
        expect((await serverState())[`participantOverflow_${roomId}`]).toBe('done')
      })
      await page.context().setOffline(false)
      await autoRetry(async () => {
        expect(await getResult('#room-result')).deep.equal({
          roomId,
          got: ['before'],
          myCause: 'ChannelOverflowError',
        })
      })
    })
  testRoomScenario<{ seen: number[]; closed: boolean }>(
    'behind',
    'room: a connected page that falls behind what the server holds is let go, with no gap in what it got',
    (r) => {
      expect(r.closed).toBe(true)
      expect(r.seen.length).lessThan(16)
      expect(r.seen).deep.equal(r.seen.map((_, n) => n))
    },
  )
  testRoomScenario<{ kept: number[] }>(
    'tail-past-memory',
    'room: memory pressure drops the oldest tail messages and logs the loss',
    (r) => {
      expect(r.kept.length).within(8, 13)
      expect(r.kept).deep.equal(Array.from(r.kept, (_, i) => 16 - r.kept.length + i))
      expectLog('lost: its tail dropped its oldest message to stay within the channel memory budget', {
        filter: (log) => log.logSource === 'stderr',
      })
    },
  )
  testRoomScenario<Record<string, string | null>>(
    'track-lossy',
    "room: each publish on a track says lossy itself, a track takes publishes with and without it, and a message's lossy: true needs a track",
    ({ noTrack, ...accepted }) => {
      expect(accepted).deep.equal({
        first: null,
        omitted: null,
        text: null,
        plain: null,
        lossyAfterPlain: null,
        defaultTrack: null,
      })
      expect(noTrack ?? 'no error').toContain('publish() options.lossy: true needs options.track')
    },
  )
  testRoomScenario<{ closeCause: unknown; myCause: unknown }>(
    'meta-flood',
    "room: a connected page whose room's events alone are more than the server holds for it is let go",
    (r) => {
      expect(r).deep.equal({ closeCause: 'ChannelOverflowError', myCause: 'ChannelOverflowError' })
    },
  )
  if (lane.canCutWire)
    test('room: lossy frames queued while the uplink reconnects share the newest receipt and deliver the newest frame', async () => {
      try {
        await navigate(`${getServerUrl()}/room`)
        await page.click('#test-room-lossy-uplink')
        await autoRetry(async () => {
          expect(await getResult('#room-result')).deep.equal({ ready: true })
        })
        await page.context().setOffline(true)
        await cutWire()
        await autoRetry(async () => {
          expect(await getResult('#room-result')).deep.equal({ queued: true })
        })
        await page.context().setOffline(false)
        await autoRetry(async () => {
          const r = await getResult<{ receipts: number; seen: number[]; listed: number }>('#room-result')
          expect(r.listed).toBe(0)
          expect(r.receipts).lessThan(20)
          expect(r.seen.at(-1)).toBe(19)
          expect(r.seen).deep.equal([...r.seen].sort((a, b) => a - b))
        })
      } finally {
        await page.context().setOffline(false)
        await page.goto('about:blank')
      }
    })
  testRoomScenario<{ refused: string | null; next: string; closed: boolean; myCause: unknown; leaves: unknown[] }>(
    'meta-past-memory',
    'room: a setMeta() larger than maxMemory rejects with ChannelOverflowError, its page stays in the room and the others see no leave',
    (r) => {
      expect(r).deep.equal({
        refused: 'ChannelOverflowError',
        next: 'accepted',
        closed: false,
        myCause: null,
        leaves: [],
      })
    },
  )
  testRoomTracksBehind(
    lane,
    'cursor',
    "room: a page offline while its room sent it more than maxMemory holds in lossy frames gets each track's newest frame, with the jump in its info.seq, and gets the reliable track and the messages whole",
    (r) => {
      expect(r).deep.include({ closed: false, myCause: null })
      const all = Array.from({ length: 16 }, (_, n) => n)
      expect(r.text.map(({ data }) => data)).deep.equal(['before', ...all.map(String)])
      expect(r.drawing.map(({ n }) => n)).deep.equal(all)
      for (const stream of [r.text, r.drawing]) {
        expect(stream.map(({ seq }) => seq - present(stream[0], 'its first').seq)).deep.equal(stream.map((_, i) => i))
      }
      // Each gets its newest, the pointer's too though it went quiet first, and its seq jumps by as many as it missed.
      for (const [stream, count] of [
        [r.pointer, 8],
        [r.cursor, 16],
      ] as const) {
        expect(stream.length).lessThan(count)
        expect(stream.at(-1)?.n).toBe(count - 1)
        const first = present(stream[0], 'its first')
        expect(stream.map(({ n, seq }) => seq - n)).deep.equal(stream.map(() => first.seq - first.n))
      }
    },
  )
  testRoomTracksBehind(
    lane,
    'drawing',
    'room: a page offline while its room sent it more than maxMemory holds on a reliable track is let go at its reconnect, with no gap in that track',
    (r) => {
      expect(r).deep.include({ closed: true, myCause: 'ChannelOverflowError' })
      expect(r.drawing.map(({ n }) => n)).deep.equal(r.drawing.map((_, i) => i))
    },
  )
  if (lane.canCutWire)
    test('room: a page offline while a text track sent it more than maxMemory holds in lossy messages gets the newest one, with the jump in its info.seq, and stays in its room; a publish on the track without lossy is never skipped, and arrives after the lossy ones before it', async () => {
      const roomId = await runServerActionOffline('text-cursor', 'roomTextCursor')
      const plain = (await serverState())[`roomTextCursorPlain_${roomId}`]
      await autoRetry(async () => {
        const r = await getResult<{
          cursor?: { n: number | 'plain'; seq: number }[]
          closed: boolean
          myCause: unknown
        }>('#room-result')
        expect(r).deep.include({ closed: false, myCause: null })
        expect(plain).toBe('published')
        const cursor = present(r.cursor, 'the cursor frames')
        expect(cursor.length).lessThan(18)
        expect(cursor.at(-1)?.n).toBe(15)
        // The order they were published in: each arrives in it, its seq jumping by as many as were skipped before it.
        const sent = [
          -1,
          ...Array.from({ length: 8 }, (_, n) => n),
          'plain',
          ...Array.from({ length: 8 }, (_, n) => n + 8),
        ]
        expect(cursor.map(({ n }) => n)).toContain('plain')
        expect(cursor.map(({ n, seq }) => seq - sent.indexOf(n))).deep.equal(
          cursor.map(() => present(cursor[0], 'its first').seq - sent.indexOf(present(cursor[0], 'its first').n)),
        )
        expect(cursor.map(({ n }) => sent.indexOf(n))).deep.equal(
          cursor.map(({ n }) => sent.indexOf(n)).sort((a, b) => a - b),
        )
      })
    })
  if (lane.canCutWire)
    test('room: a page offline while reliable messages pass 7/8 of maxMemory, its publish waiting for a receipt, is let go: no message and no receipt crosses what it missed', async () => {
      await runServerActionOffline('reliable-gap', 'roomReliableGap')
      await autoRetry(async () => {
        const r = await getResult<{ received?: string[]; receipt: string | null; closed: boolean; myCause: unknown }>(
          '#room-result',
        )
        expect(r).deep.equal({
          ...r,
          received: ['before'],
          receipt: 'ChannelOverflowError',
          closed: true,
          myCause: 'ChannelOverflowError',
        })
      })
    })
  if (lane.canCutWire)
    test("room: a page offline with only lossy frames waiting is not let go over them where the server still holds each track's newest", async () => {
      await runServerActionOffline('lossy-near-budget', 'roomLossyNearBudget')
      await autoRetry(async () => {
        const { tracks, closed, backlogClosed } = await getResult<{
          tracks?: string[]
          closed?: boolean
          backlogClosed?: boolean
        }>('#room-result')
        expect(closed).toBe(false)
        expect(tracks).deep.equal(['a', 'b', 'c'])
        expect(backlogClosed).toBe(true)
      })
    })
}

/** Runs the room scenario `id`, whose result names its room, then its server `action` while the page is offline; the
 *  room's id. */
async function runServerActionOffline(id: string, action: string): Promise<string> {
  await navigate(`${getServerUrl()}/room`)
  await page.click(`#test-room-${id}`)
  let roomId = ''
  await autoRetry(async () => {
    roomId = (await getResult<{ roomId: string }>('#room-result')).roomId
    expect(roomId).match(new RegExp(`^e2e-${id}:`))
  })
  await page.context().setOffline(true)
  await cutWire()
  await runServerAction(`${action}_${roomId}`)
  await autoRetry(async () => {
    expect((await serverState())[`${action}_${roomId}`]).toBe('done')
  })
  await page.context().setOffline(false)
  return roomId
}

type TracksBehind = {
  text: { data: string; seq: number }[]
  pointer: { n: number; seq: number }[]
  cursor: { n: number; seq: number }[]
  drawing: { n: number; seq: number }[]
  closed: boolean
  myCause: unknown
}

/** A page offline while its room's speaker sends 8 lossy `pointer` frames, then 16 rounds of a lossy `cursor` frame, a
 *  reliable `drawing` frame and a message, the `scenario`'s track 4 MiB in all. */
function testRoomTracksBehind(
  lane: LaneView,
  scenario: 'cursor' | 'drawing',
  name: string,
  validate: (r: TracksBehind) => void,
) {
  if (lane.canCutWire)
    test(name, async () => {
      await runServerActionOffline(`tracks-${scenario}`, 'roomTracks')
      await autoRetry(async () => validate(await getResult<TracksBehind>('#room-result')))
    })
}

/** Runs on Redis. */
function testRoomPublishHold() {
  testRoomScenario<{ serverOutcomes: string[]; seen: string[] }>(
    'hold',
    "room: publishes made in a new subscription's turn, past 2 MiB together, wait for it and all reach it",
    (r) => {
      expect(r.serverOutcomes).deep.equal(['sent', 'sent', 'sent'])
      expect(r.seen).deep.equal(['1', '2', '3'])
    },
  )
}

/** A participant's presence, on pages and between them: what each view
 *  shows, how often, and what it costs. */
function testRoomPresence(lane: LaneView) {
  testRoomScenario<{ shown: unknown[]; calls: number; changes: number }>(
    'presence-burst',
    "room: a participant's presence updated 120 times at once reaches another view once",
    (r) => {
      expect(r.shown).deep.equal([['Mover', { x: 120 }]])
      // The listener's call when added, and one for the burst.
      expect(r.calls).lessThanOrEqual(2)
      expect(r.changes).toBe(0)
    },
  )
  // Its presence at once, then only its changes, and none it missed while the page
  // didn't listen; the page gets no presence of a participant it doesn't follow.
  test("room: a participant's presence listener gets that participant's presence alone", async () => {
    const presenceFrames: string[] = []
    const onWebSocket = (ws: WebSocket) =>
      ws.on('framereceived', ({ payload }) => {
        const text = payload.toString()
        if (text.includes('"__r":"presence"')) presenceFrames.push(text)
      })
    page.on('websocket', onWebSocket)
    try {
      await retryOnNetworkChange(async (cut) => {
        presenceFrames.length = 0
        await navigate(`${getServerUrl()}/room`)
        await page.click('#test-room-presence-member')
        await autoRetry(async () => {
          if (cut()) return
          const { ann, cy, ...r } = await getResult<Record<string, unknown>>('#room-result')
          expect(r).deep.equal({
            heard: [null, { x: 1 }],
            rebound: [{ x: 1 }],
            cyHeard: [null, { x: 0 }],
            late: [{ x: 1 }],
            benHeard: [null, { x: 2 }],
            again: [null],
            benAgain: [null, { x: 3 }],
            sameSnapshot: true,
          })
          if (lane.transports[0] !== 'ws') return
          // Cy's presence changed in the same tick as Ann's, while
          // the page followed Ann alone.
          const annFrame = presenceFrames.find((text) => text.includes(String(ann)))
          expect(present(annFrame, "Ann's presence frame")).not.include(String(cy))
        })
      })
    } finally {
      page.off('websocket', onWebSocket)
      await page.goto('about:blank')
    }
  })
  testRoomScenario<{
    watcher: unknown
    own: unknown
    mine: unknown
    afterUnfollow: unknown
    afterLeave: unknown
    mineAfterLeave: unknown
  }>('presence-self', 'room: presence reaches every view, its own included, until its participant leaves', (r) => {
    const both = [
      ['Quiet', { at: 1 }],
      ['Lone', { at: 2 }],
    ]
    expect(r).deep.equal({
      watcher: both,
      own: both,
      mine: { at: 1 },
      afterUnfollow: { own: both, mine: { at: 1 } },
      afterLeave: [['Lone', { at: 2 }]],
      mineAfterLeave: null,
    })
  })
  if (lane.redis) {
    test('room: the first presence listener subscribes the presence channel', async () => {
      await navigate(`${getServerUrl()}/room`)
      try {
        await page.click('#test-room-presence-unused')
        let roomId = ''
        await autoRetry(async () => {
          roomId = textAt(await getResult('#room-result'), 'roomId')
        })
        const channels = () => getRedisChannels(`*${encodeURIComponent(roomId)}*presence`)
        expect(await channels()).deep.equal([])
        await page.click('#test-room-presence-unused-listen')
        await autoRetry(async () => expect(await channels()).lengthOf(1))
      } finally {
        await page.goto('about:blank')
      }
    })
  }
  test('room: in a chat, everyone sees what the others type until they send or clear it', async () => {
    const chatId = `e2e-chat:${crypto.randomUUID()}`
    const alice = await openChat(chatId, 'Alice', 'join')
    const bob = await openChat(chatId, 'Bob', 'join')
    let carol: Awaited<ReturnType<typeof openChat>> | undefined
    try {
      await bob.tab.fill('#chat-draft', 'hello')
      await autoRetry(async () => expect(await alice.typing()).deep.equal(['Bob: hello']))
      // Her server set her presence before returning her.
      carol = await openChat(chatId, 'Carol', 'sign-in')
      await autoRetry(async () => {
        expect(await present(carol, 'Carol').typing()).deep.equal(['Bob: hello', 'Carol: …'])
        expect(await alice.typing()).deep.equal(['Bob: hello', 'Carol: …'])
      })
      await bob.tab.fill('#chat-draft', '')
      await autoRetry(async () => expect(await alice.typing()).deep.equal(['Carol: …']))
      await bob.tab.fill('#chat-draft', 'bye')
      await autoRetry(async () => expect(await alice.typing()).deep.equal(['Bob: bye', 'Carol: …']))
      await bob.tab.press('#chat-draft', 'Enter')
      await autoRetry(async () => {
        expect(await alice.typing()).deep.equal(['Carol: …'])
        expect(await alice.activity('bye')).deep.equal(['bye'])
        expect(await present(carol, 'Carol').typing()).deep.equal(['Carol: …'])
        expect(await bob.typing()).deep.equal(['Carol: …'])
      })
      if (lane.transports[0] === 'ws') {
        expect(alice.presenceFrames()).greaterThan(0)
        // Bob's own typing updates apply locally and never echo back over the
        // wire: his one frame is Carol's.
        expect(bob.presenceFrames()).toBe(1)
      }
      // Carol joined on the server (`{ chat, me }`): her typing applies locally
      // to her room without echoing back.
      const carolFramesBefore = carol.presenceFrames()
      const aliceFramesBefore = alice.presenceFrames()
      await carol.tab.fill('#chat-draft', 'hi')
      await autoRetry(async () => {
        expect(await alice.typing()).deep.equal(['Carol: hi'])
        expect(await present(carol, 'Carol').typing()).deep.equal(['Carol: hi'])
      })
      await carol.tab.press('#chat-draft', 'Enter')
      await autoRetry(async () => {
        expect(await alice.typing()).deep.equal([])
        expect(await bob.typing()).deep.equal([])
        expect(await present(carol, 'Carol').typing()).deep.equal([])
      })
      if (lane.transports[0] === 'ws') {
        expect(alice.presenceFrames()).greaterThan(aliceFramesBefore)
        expect(carol.presenceFrames()).toBe(carolFramesBefore)
      }
      // Her server clears what her page shares.
      await carol.tab.fill('#chat-draft', 'later')
      await autoRetry(async () => {
        expect(await alice.typing()).deep.equal(['Carol: later'])
        expect(await bob.typing()).deep.equal(['Carol: later'])
      })
      await runServerAction(`chatClear_${chatId}_Carol`)
      await autoRetry(async () => {
        expect(await alice.typing()).deep.equal([])
        expect(await bob.typing()).deep.equal([])
        expect(await present(carol, 'Carol').typing()).deep.equal([])
      })
      if (!lane.canCutWire) return
      // Carol's draft and its clear reached Bob before his count: no
      // frame of theirs lands after it.
      const bobFramesBeforeCut = bob.presenceFrames()
      await bob.tab.fill('#chat-draft', 'back soon')
      await autoRetry(async () => expect(await alice.typing()).deep.equal(['Bob: back soon']))
      await bob.context.setOffline(true)
      await cutWire()
      await autoRetry(async () => expect(await alice.typing()).deep.equal(['Bob: back soon (reconnecting…)']))
      await bob.context.setOffline(false)
      await autoRetry(async () => expect(await alice.typing()).deep.equal(['Bob: back soon']))
      if (lane.transports[0] === 'ws') expect(bob.presenceFrames()).toBe(bobFramesBeforeCut)
    } finally {
      await alice.context.close()
      await bob.context.close()
      await carol?.context.close()
    }
  })
}

/** Tests that wait out Room's fixed timeouts, run in one lane. */
function testRoomRedisSubscriberDropped() {
  testRoomScenario<{ received: number; inOrder: boolean }>(
    'subscriber-dropped',
    "room: Redis drops a server's subscriber connection during publishes: each message arrives, once and in order",
    (r) => {
      expect(r).deep.equal({ received: 600, inOrder: true })
      expectLog('Redis subscriber connection closed')
    },
  )
  testRoomScenario<{ reported: string[]; arrivedAfter: number }>(
    'dropped-at-rest',
    "room and broadcast: Redis drops a server's subscriber connection with nothing published meanwhile: no lane reports a loss",
    (r) => {
      expect(r.reported).deep.equal([])
      // The room's message, three binary frames, and the key's message of each kind.
      expect(r.arrivedAfter).toBe(6)
      expectLog('Redis subscriber connection closed')
    },
  )
  testRoomScenario<{ reported: string[]; arrivedAfter: number }>(
    'rewound',
    "room and broadcast: a failover rewinds Redis across a server's dropped subscriber connection: each lane that delivered past it goes on with the new history, and only the two it has nothing of report a loss",
    (r) => {
      expect(r.reported.length).toBe(2)
      expect(r.arrivedAfter).toBe(3)
      expectLog('Redis subscriber connection closed')
    },
  )
}

type TwoRoutes = { recordsLost: number; everyTrack: string[]; everyMember: string[] }

const twoRoutesHeard = (recordsLost: number): TwoRoutes => {
  const each = Array.from({ length: 80 }, (_, n) => `m${n + 1}`)
  return { recordsLost, everyTrack: each, everyMember: each }
}

function testRoomRedisOrderStartsOver() {
  testRoomScenario<TwoRoutes>(
    'two-routes-start-over',
    "room: a handle that hears a member's track through two subscriptions gets each of her frames once on each listener, also once Redis lost her order record and her frames start over",
    (r) => {
      expect(r).deep.equal(twoRoutesHeard(1))
      expectLog('Room delivery handoff')
    },
  )
}

function testRoomStaleRead() {
  test("room: a server's room that nothing follows warns, naming it, when read a heartbeat after its Room.get(); a room read right after its own Room.get() doesn't", async () => {
    await navigate(`${getServerUrl()}/room`)
    await page.click('#test-room-stale-read')
    let keptId = ''
    await autoRetry(
      async () => {
        const r = await getResult<{ keptId: string; kept: number; fresh: number }>('#room-result')
        keptId = r.keptId
        expect(r).deep.equal({ keptId, kept: 0, fresh: 0 })
      },
      { timeout: 60_000 },
    )
    // Any other warning, such as one for the room read after its own Room.get(), is a log the test doesn't expect.
    expectLog(`Room '${keptId}' was read`)
  })
}

function testRoomRedisPublishLimit() {
  testRoomScenario<{ refused: string; received: number[] }>(
    'over-redis-limit',
    "room: a member's publish of the Redis backend's ceiling, binary or text, arrives, and one byte past it rejects",
    (r) => {
      expect(r).deep.equal({ refused: 'ChannelOverflowError', received: [28 * 1024 * 1024, 28 * 1024 * 1024 - 2] })
    },
  )
}

function testRoomLongWaits() {
  testRoomStaleRead()

  test('room: a tail nobody subscribes to within 60 seconds drops what it held, and the server logs it', async () => {
    await navigate(`${getServerUrl()}/room`)
    await page.click('#test-room-tail-lease')
    await autoRetry(
      async () => {
        expect(await getResult('#room-result')).deep.equal({ received: ['live'] })
      },
      { timeout: 75_000 },
    )
    expectLog('lost: its tail dropped the message it held, as no page subscribed within 60 s', {
      filter: (log) => log.logSource === 'stderr',
    })
  })

  test("room: a store write that fails once heals at the next heartbeat: a page's view keeps its room open, and a failed join leaves no member", async () => {
    await navigate(`${getServerUrl()}/room`)
    await page.click('#test-room-hiccups-heartbeat')
    let viewRoomId = ''
    await autoRetry(
      async () => {
        const r = await getResult<{ viewRoom: { listed: string[] } }>('#room-result')
        viewRoomId = r.viewRoom.listed[0] ?? ''
        expect(r).deep.equal({
          viewRoom: { listed: [viewRoomId], isClosed: false },
          joinRoom: { firstJoin: 'Internal Server Error — see server logs', listed: ['Second'], count: 1 },
        })
      },
      { timeout: 60_000 },
    )
    expect(viewRoomId).match(/^e2e-hiccup-view:/)
  })

  test('room: a room of 100,000 members reaches a page with its roster, with a join and a leave landing meanwhile, and the server answers the page promptly through a heartbeat', async () => {
    await navigate(`${getServerUrl()}/room`)
    await page.click('#test-room-scale')
    await autoRetry(
      async () => {
        const r = await getResult<{ roster: unknown; pings: number; maxPingMs: number }>('#room-result')
        expect(r.roster).deep.equal({ count: 100_000, listed: 100_000, late: true, m0: false })
        expect(r.pings).greaterThan(100)
        expect(r.maxPingMs).lessThan(1_000)
      },
      { timeout: 110_000 },
    )
  })
}
