import { afterEach, expect, it, vi } from 'vitest'
import { PublishBody } from 'telefunc/__internal'
import { getRoomPlane } from '../../backend/plane.js'
import { RoomModel } from '../../shared/RoomModel.js'
import type { MemberWants, PresenceEntry, RoomPresenceEvent } from '../../shared/protocol.js'
import { decodePresenceRelay, encodePresenceRelay } from './lanes.js'
import { PresenceExchange, type PresencePage } from './PresenceExchange.js'

const EVERY_MEMBER: MemberWants = { all: true, members: new Set() }
const only = (...members: string[]): MemberWants => ({ all: false, members: new Set(members) })

afterEach(() => {
  vi.useRealTimers()
  vi.restoreAllMocks()
})

/** The exchange of a room whose members are `a` and `b`, what it relays, and what each body it makes carries. */
function exchangeOf() {
  vi.useFakeTimers()
  const seed = ['a', 'b'].map((id) => ({ id, meta: {}, joinedAt: 0, metaSeq: 0 }))
  const owner = { onMemberLeft() {}, onMemberMeta() {} }
  const model = new RoomModel({ roomId: 'room', meta: [], seed, metaSeq: 0, owner })
  const incarnation = { id: 'room', inc: 'inc', hold: { emptyTimeout: 0, departureTimeout: 0 } }
  const exchange = new PresenceExchange({ incarnation, model, instance: 'here' })
  const relays: PresenceEntry[][] = []
  vi.spyOn(getRoomPlane(), 'relay').mockImplementation((_id, _inc, payload) => {
    relays.push(decodePresenceRelay(payload).entries)
  })
  const events = new Map<PublishBody, RoomPresenceEvent>()
  const from = PublishBody.from.bind(PublishBody)
  vi.spyOn(PublishBody, 'from').mockImplementation((payload, ...rest) => {
    const body = from(payload, ...rest)
    events.set(body, JSON.parse(payload as string))
    return body
  })
  /** A page that wants `wants`, holds each body until it takes it, and takes none while its wire is detached. */
  const pageOf = (wants = EVERY_MEMBER) => {
    const got: RoomPresenceEvent[] = []
    const bodies: PublishBody[] = []
    let holds = false
    let isAttached = true
    const page: PresencePage = {
      get isAttached() {
        return isAttached
      },
      takesPresence: () => isAttached && !holds,
      relayEventBody: (body) => {
        holds = true
        bodies.push(body)
        got.push(events.get(body)!)
      },
    }
    exchange.want(page, wants)
    const attach = (on: boolean) => {
      isAttached = on
      if (on) exchange.attached(page)
    }
    return { page, got, bodies, take: () => (holds = false), attach }
  }
  return { model, exchange, relays, pageOf, tick: () => vi.advanceTimersByTimeAsync(33) }
}

it('sends a page that fell behind all of it once it took what it held, losing no member', async () => {
  const { exchange, pageOf, tick } = exchangeOf()
  const behind = pageOf()
  const current = pageOf()
  exchange.set('a', 'a1')
  await tick()
  current.take()
  exchange.set('a', 'a2')
  exchange.set('b', 'b1')
  await tick()
  current.take()
  exchange.set('a', 'a3')
  await tick()
  behind.take()
  await tick()
  expect({ behind: behind.got, current: current.got }).toEqual({
    behind: [
      { __r: 'presence', entries: [['a', 'a1']], all: true },
      {
        __r: 'presence',
        entries: [
          ['a', 'a3'],
          ['b', 'b1'],
        ],
        all: true,
      },
    ],
    current: [
      { __r: 'presence', entries: [['a', 'a1']], all: true },
      {
        __r: 'presence',
        entries: [
          ['a', 'a2'],
          ['b', 'b1'],
        ],
      },
      { __r: 'presence', entries: [['a', 'a3']] },
    ],
  })
})

it('arms no timer for a detached page that fell behind, and sends it all of it once it attaches', async () => {
  const { exchange, pageOf, tick } = exchangeOf()
  const page = pageOf()
  await tick()
  page.take()
  page.attach(false)
  exchange.set('a', 'a1')
  await tick()
  const timersWhileAway = vi.getTimerCount()
  await vi.advanceTimersByTimeAsync(10_000)
  page.attach(true)
  await tick()
  expect({ timersWhileAway, page: page.got }).toEqual({
    timersWhileAway: 0,
    page: [
      { __r: 'presence', entries: [], all: true },
      { __r: 'presence', entries: [['a', 'a1']], all: true },
    ],
  })
})

it("relays a member's presence only when it changed, takes it when it leaves, and relays what the members here have again when asked", async () => {
  const { model, exchange, relays, tick } = exchangeOf()
  exchange.set('a', 'a1')
  exchange.set('b', 'b1')
  exchange.set('c', null)
  await tick()
  model.applyLeave('b', { type: 'left' })
  exchange.forget('b')
  exchange.onAsk({ __r: 'presence-ask', instance: 'here' })
  await tick()
  exchange.onAsk({ __r: 'presence-ask', instance: 'there' })
  await tick()
  expect({ relays, presence: [...model.entries()].map(({ id, presence }) => [id, presence?.serialized]) }).toEqual({
    relays: [
      [
        ['a', 'a1'],
        ['b', 'b1'],
      ],
      [['a', 'a1']],
    ],
    presence: [['a', 'a1']],
  })
})

it('forgets what other processes relayed once its lane may miss a relay, and sends a page their clears', async () => {
  const { model, exchange, pageOf, tick } = exchangeOf()
  const relayed = (entries: PresenceEntry[]) => exchange.onRelay(encodePresenceRelay({ instance: 'there', entries }))
  const current = pageOf()
  const held = pageOf()
  exchange.set('b', 'b1')
  relayed([['a', 'a1']])
  await tick()
  current.take()
  relayed([['a', 'a2']])
  exchange.forgetRelayed()
  await tick()
  held.take()
  await tick()
  const all = {
    __r: 'presence',
    entries: [
      ['a', 'a1'],
      ['b', 'b1'],
    ],
    all: true,
  }
  expect({
    current: current.got,
    held: held.got,
    presence: [...model.entries()].map(({ id, presence }) => [id, presence?.serialized]),
  }).toEqual({
    current: [all, { __r: 'presence', entries: [['a', null]] }],
    held: [all, { __r: 'presence', entries: [['b', 'b1']], all: true }],
    presence: [
      ['a', undefined],
      ['b', 'b1'],
    ],
  })
})

it("sends a page that wants one member's presence that member's alone, and nothing while another moves", async () => {
  const { exchange, pageOf, tick } = exchangeOf()
  exchange.set('a', 'a1')
  exchange.set('b', 'b1')
  await tick()
  const page = pageOf(only('b'))
  await tick()
  exchange.set('a', 'a2')
  await tick()
  page.take()
  await tick()
  exchange.set('a', 'a3')
  await tick()
  exchange.set('b', 'b2')
  await tick()
  expect(page.got).toEqual([
    { __r: 'presence', entries: [['b', 'b1']], all: true },
    { __r: 'presence', entries: [['b', 'b2']] },
  ])
})

it('shares one body among the pages that want every member that changed', async () => {
  const { exchange, pageOf, tick } = exchangeOf()
  const first = pageOf()
  const second = pageOf()
  const ofBoth = pageOf(only('a', 'b'))
  const ofA = pageOf(only('a'))
  await tick()
  for (const page of [first, second, ofBoth, ofA]) page.take()
  exchange.set('a', 'a1')
  exchange.set('b', 'b1')
  await tick()
  const shared = [second, ofBoth].map((page) => page.bodies[1] === first.bodies[1])
  expect({ shared, first: first.got[1], ofA: ofA.got[1] }).toEqual({
    shared: [true, true],
    first: {
      __r: 'presence',
      entries: [
        ['a', 'a1'],
        ['b', 'b1'],
      ],
    },
    ofA: { __r: 'presence', entries: [['a', 'a1']] },
  })
})

it('sends a page all of what it wants once it wants another member, and nothing again when it wants fewer', async () => {
  const { exchange, pageOf, tick } = exchangeOf()
  exchange.set('a', 'a1')
  exchange.set('b', 'b1')
  await tick()
  const watcher = pageOf(only('b'))
  await tick()
  watcher.take()
  const widened = exchange.want(watcher.page, only('a', 'b'))
  await tick()
  watcher.take()
  exchange.want(watcher.page, EVERY_MEMBER)
  await tick()
  watcher.take()
  exchange.want(watcher.page, only('a'))
  await tick()
  exchange.set('b', 'b2')
  exchange.set('a', 'a2')
  await tick()
  const stopped = exchange.want(watcher.page, null)
  expect({ widened, stopped, wanted: exchange.wanted, got: watcher.got }).toEqual({
    widened: false,
    stopped: true,
    wanted: false,
    got: [
      { __r: 'presence', entries: [['b', 'b1']], all: true },
      {
        __r: 'presence',
        entries: [
          ['a', 'a1'],
          ['b', 'b1'],
        ],
        all: true,
      },
      {
        __r: 'presence',
        entries: [
          ['a', 'a1'],
          ['b', 'b1'],
        ],
        all: true,
      },
      { __r: 'presence', entries: [['a', 'a2']] },
    ],
  })
})

it('sends a page all of what it wants once its wire attaches again, though nothing changed while it was away', async () => {
  const { exchange, pageOf, tick } = exchangeOf()
  exchange.set('a', 'a1')
  exchange.set('b', 'b1')
  await tick()
  const page = pageOf(only('b'))
  await tick()
  page.take()
  page.attach(false)
  await tick()
  page.attach(true)
  await tick()
  expect(page.got).toEqual([
    { __r: 'presence', entries: [['b', 'b1']], all: true },
    { __r: 'presence', entries: [['b', 'b1']], all: true },
  ])
})
