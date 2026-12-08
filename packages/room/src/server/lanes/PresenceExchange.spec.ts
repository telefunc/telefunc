import { afterEach, expect, it, vi } from 'vitest'
import { PublishBody } from 'telefunc/__internal'
import { getRoomPlane } from '../../backend/plane.js'
import { RoomModel } from '../../shared/RoomModel.js'
import type { PresenceEntry, RoomPresenceEvent } from '../../shared/protocol.js'
import { decodePresenceRelay, encodePresenceRelay } from './lanes.js'
import { PresenceExchange, type PresencePage } from './PresenceExchange.js'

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
  /** A page that holds each body until it takes it, and takes none while its wire is detached. */
  const pageOf = () => {
    const got: RoomPresenceEvent[] = []
    let holds = false
    let isAttached = true
    const page: PresencePage = {
      get isAttached() {
        return isAttached
      },
      takesPresence: () => isAttached && !holds,
      relayEventBody: (body) => {
        holds = true
        got.push(events.get(body)!)
      },
    }
    exchange.want(page, true)
    const attach = (on: boolean) => {
      isAttached = on
      if (on) exchange.attached(page)
    }
    return { got, take: () => (holds = false), attach }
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

it("takes a member's presence when it leaves, and relays what the members here have again when asked", async () => {
  const { model, exchange, relays, tick } = exchangeOf()
  exchange.set('a', 'a1')
  exchange.set('b', 'b1')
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

it('forgets what other processes relayed once its lane may miss a relay, and sends a page all of it again', async () => {
  const { model, exchange, pageOf, tick } = exchangeOf()
  const relayed = (entries: PresenceEntry[]) => exchange.onRelay(encodePresenceRelay({ instance: 'there', entries }))
  const page = pageOf()
  exchange.set('b', 'b1')
  relayed([['a', 'a1']])
  await tick()
  page.take()
  relayed([['a', 'a2']])
  exchange.forgetRelayed()
  await tick()
  expect({
    page: page.got,
    presence: [...model.entries()].map(({ id, presence }) => [id, presence?.serialized]),
  }).toEqual({
    page: [
      {
        __r: 'presence',
        entries: [
          ['a', 'a1'],
          ['b', 'b1'],
        ],
        all: true,
      },
      { __r: 'presence', entries: [['b', 'b1']], all: true },
    ],
    presence: [
      ['a', undefined],
      ['b', 'b1'],
    ],
  })
})
