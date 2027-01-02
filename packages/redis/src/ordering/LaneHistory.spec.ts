import { describe, expect, it } from 'vitest'
import { LaneHistory, replayInOrder, type LaneFrame, type LaneRoute } from './LaneHistory.js'
import { NO_MESSAGE, type MessageId } from './messageId.js'
import { NO_START, type LaneRecord } from './orderRecord.js'

/** A Redis node's history of one lane: each commit names the one before it, as commands.ts's scripts write it. Its
 *  messages come from a connection of its own. */
class Node {
  private static nodes = 0
  private readonly sender = BigInt(++Node.nodes)
  private sent = 0
  place = 0
  last = NO_MESSAGE
  /** A replica promoted from `from`, as it stood: its next commits replace what `from` committed since. */
  static promoted(from: Node): Node {
    return Object.assign(new Node(), { place: from.place, last: from.last })
  }
  commit(name: string, via: LaneRoute): LaneFrame {
    return this.take(name, { sender: this.sender, count: ++this.sent, again: false }, via)
  }
  /** Commits a message another try of which may have run. */
  commitAgain(frame: LaneFrame): LaneFrame {
    return this.take(name(frame), { ...frame.id, again: true }, frame.via)
  }
  start(): LaneRecord {
    return { place: this.place, id: this.last, reliable: { place: this.place, timestamp: 0 } }
  }
  private take(name: string, id: MessageId, via: LaneRoute): LaneFrame {
    const place = ++this.place
    const prev = this.last
    this.last = id
    const info = { seq: place, timestamp: 0 }
    return { lane: '', payload: new TextEncoder().encode(name), info, token: null, reread: false, place, id, prev, via }
  }
}

function establish(lane: LaneHistory, route: LaneRoute, ready: Parameters<LaneHistory['replay']>[1]): void {
  replayInOrder([lane.replay(route, ready)])
}

/** A subscription on one channel that carries the lane: what it delivers and reports. A fork makes it read where its
 *  key stands: until `read`, what it brings waits, as an attempt's early frames do. */
function route(log: string[]) {
  let reading: LaneFrame[] | null = null
  const route: LaneRoute & {
    offer(lane: LaneHistory, frame: LaneFrame): void
    read(lane: LaneHistory, start: LaneRecord, history?: string): void
  } = {
    history: null,
    deliver: (frame, rewound) => void log.push(`${name(frame)}${rewound ? ' rewound' : ''}`),
    dropped: () => {},
    forked(frame) {
      log.push(`forked ${name(frame)}`)
      reading ??= []
      reading.push({ ...frame, reread: true })
    },
    offer(lane, frame) {
      if (reading !== null) reading.push(frame)
      else lane.offer(frame)
    },
    read(lane, start, history = 'a') {
      const early = reading ?? []
      reading = null
      establish(lane, route, { start, early, resuming: true, history })
    },
  }
  return route
}
const name = (frame: LaneFrame) => new TextDecoder().decode(frame.payload)

function lane(...routes: LaneRoute[]): LaneHistory {
  const history = new LaneHistory()
  for (const each of routes) history.routes.add(each)
  return history
}

describe('LaneHistory', () => {
  it('has the route read, at the first frame after a promotion during its first start read', () => {
    const log: string[] = []
    const E = route(log)
    const A = new Node()
    for (const i of [1, 2, 3]) A.commit(`x${i}`, E)
    const B = Node.promoted(A)
    for (const i of [4, 5, 6]) A.commit(`x${i}`, E)
    const history = lane(E)
    const early = [B.commit('y4', E), B.commit('y5', E)]
    establish(history, E, { start: A.start(), early, resuming: false, history: 'a' })
    E.offer(history, B.commit('y6', E))
    // What Redis keeps after x3, the last commit both have.
    for (const frame of early) E.offer(history, frame)
    E.read(history, B.start(), 'b')
    expect(log).toEqual(['forked y6', 'y4 rewound', 'y5', 'y6'])
  })

  it('drops the early frames its start covers', () => {
    const log: string[] = []
    const E = route(log)
    const A = new Node()
    const early = [1, 2, 3, 4, 5, 6].map((i) => A.commit(`x${i}`, E)).slice(3)
    const history = lane(E)
    establish(history, E, { start: A.start(), early, resuming: false, history: 'a' })
    E.offer(history, A.commit('x7', E))
    expect(log).toEqual(['x7'])
  })

  it('has each route that brings a fork read, then delivers both sides once each, as two routes bring them in either order', () => {
    for (const order of [
      ['E:x11', 'E:y11', 'M:y11', 'M:x11'],
      ['E:y11', 'E:x11', 'M:x11', 'M:y11'],
    ]) {
      const log: string[] = []
      const E = route(log)
      const M = route(log)
      const A = new Node()
      const history = lane(E, M)
      establish(history, E, { start: NO_START, early: [], resuming: false, history: 'a' })
      establish(history, M, { start: NO_START, early: [], resuming: false, history: 'a' })
      for (let i = 1; i <= 10; i++) {
        const frame = A.commit(`x${i}`, E)
        E.offer(history, frame)
        M.offer(history, { ...frame, via: M })
      }
      const B = Node.promoted(A)
      const x11 = A.commit('x11', E)
      const y11 = B.commit('y11', E)
      for (const step of order) {
        const [via, which] = step.split(':')
        const brought = via === 'E' ? E : M
        brought.offer(history, { ...(which === 'x11' ? x11 : y11), via: brought })
      }
      // B is the key's master now: each route's read finds its history.
      for (const brought of [E, M]) brought.read(history, B.start(), 'b')
      const y12 = B.commit('y12', E)
      E.offer(history, y12)
      M.offer(history, { ...y12, via: M })
      const [first, second] = order[0] === 'E:x11' ? ['x11', 'y11'] : ['y11', 'x11']
      expect(log.slice(10)).toEqual([first, `forked ${second}`, `forked ${second}`, `${second} rewound`, 'y12'])
    }
  })

  it('reads a lane that starts anew once per route, and delivers every new frame once, on two routes', () => {
    const log: string[] = []
    const E = route(log)
    const M = route(log)
    const history = lane(E, M)
    establish(history, E, { start: NO_START, early: [], resuming: false, history: 'a' })
    establish(history, M, { start: NO_START, early: [], resuming: false, history: 'a' })
    for (const prefix of ['a', 'b']) {
      // The second run starts at place 1 again, as after its order record was deleted.
      const node = new Node()
      for (let i = 1; i <= 40; i++) {
        const frame = node.commit(`${prefix}${i}`, E)
        E.offer(history, frame)
        M.offer(history, { ...frame, via: M })
        // The record each route's read finds stands at the first frame of the second run.
        if (prefix === 'b' && i === 1) for (const brought of [E, M]) brought.read(history, node.start())
      }
    }
    expect(log.filter((entry) => entry.startsWith('forked'))).toEqual(['forked b1', 'forked b1'])
    const delivered = log.filter((entry) => !entry.startsWith('forked'))
    expect(delivered.map((entry) => entry.split(' ')[0])).toEqual([
      ...Array.from({ length: 40 }, (_, i) => `a${i + 1}`),
      ...Array.from({ length: 40 }, (_, i) => `b${i + 1}`),
    ])
  })

  it('drops a copy however many messages later', () => {
    const log: string[] = []
    const E = route(log)
    const M = route(log)
    const A = new Node()
    const history = lane(E, M)
    establish(history, E, { start: NO_START, early: [], resuming: false, history: 'a' })
    establish(history, M, { start: NO_START, early: [], resuming: false, history: 'a' })
    const x1 = A.commit('x1', E)
    for (const frame of [x1, ...Array.from({ length: 33 }, (_, i) => A.commit(`x${i + 2}`, E))]) E.offer(history, frame)
    M.offer(history, { ...x1, via: M })
    expect(log.slice(34)).toEqual([])
  })

  it('has the route read a hole once its wait ends, and drops its late original', async () => {
    const log: string[] = []
    const E = route(log)
    const A = new Node()
    const history = lane(E)
    establish(history, E, { start: NO_START, early: [], resuming: false, history: 'a' })
    const x1 = A.commit('x1', E)
    const x2 = A.commit('x2', E)
    const x3 = A.commit('x3', E)
    E.offer(history, x1)
    E.offer(history, x3)
    await new Promise((resolve) => setTimeout(resolve, 1_050))
    E.offer(history, x2)
    E.read(history, A.start())
    E.offer(history, x2)
    expect(log).toEqual(['x1', 'forked x3', 'x2', 'x3'])
  })

  it('drops a message sent again, and goes on after it', () => {
    const log: string[] = []
    const E = route(log)
    const A = new Node()
    const history = lane(E)
    establish(history, E, { start: NO_START, early: [], resuming: false, history: 'a' })
    const x1 = A.commit('x1', E)
    for (const frame of [x1, A.commit('x2', E), A.commitAgain(x1), A.commit('x3', E)]) E.offer(history, frame)
    expect(log).toEqual(['x1', 'x2', 'x3'])
  })

  it('after a failover, misses what came before a message sent again', () => {
    const log: string[] = []
    const E = route(log)
    const A = new Node()
    const history = lane(E)
    establish(history, E, { start: NO_START, early: [], resuming: false, history: 'a' })
    const x1 = A.commit('x1', E)
    const B = Node.promoted(A)
    const [x2, x3] = [A.commit('x2', E), A.commit('x3', E)]
    for (const frame of [x1, x2, x3]) E.offer(history, frame)
    // x3 is at its place again, after a message in x2's.
    const [y2, again] = [B.commit('y2', E), B.commitAgain(x3)]
    expect(history.has(B.start())).toBe(false)
    expect(history.missedOf([x1, y2, again])).toEqual({ shared: true, missed: [y2, again] })
  })

  it('on a resume ahead to a history it never saw, delivers the early frames below its last place too, in order', () => {
    const log: string[] = []
    const E = route(log)
    const A = new Node()
    const history = lane(E)
    establish(history, E, { start: NO_START, early: [], resuming: false, history: 'a' })
    E.offer(history, A.commit('x1', E))
    // Restarted empty: two commits of the new history reached the new subscription before its start read.
    const B = new Node()
    const early = [B.commit('y1', E), B.commit('y2', E)]
    establish(history, E, { start: B.start(), early, resuming: true, history: 'a' })
    E.offer(history, B.commit('y3', E))
    expect(log).toEqual(['x1', 'y1 rewound', 'y2', 'y3'])
  })

  it('on a resume from another authority, goes on at the tip, ahead or behind', () => {
    for (const form of ['tip', 'ahead', 'behind'] as const) {
      const log: string[] = []
      const E = route(log)
      const A = new Node()
      const history = lane(E)
      establish(history, E, { start: NO_START, early: [], resuming: false, history: 'a' })
      const [x1, x2, x3] = [A.commit('x1', E), A.commit('x2', E), A.commit('x3', E)]
      for (const frame of [x1, x2, x3]) E.offer(history, frame)
      // The new authority holds the lane as it stood at x3, at x2, or past it with two commits the route never brought.
      const B = Node.promoted(A)
      let expected = 'y6'
      if (form === 'behind') {
        B.place = 2
        B.last = x2.id
        expected = 'y6 rewound'
      }
      if (form === 'ahead') for (const i of [4, 5]) B.commit(`y${i}`, E)
      establish(history, E, { start: B.start(), early: [], resuming: true, history: 'b' })
      E.offer(history, B.commit('y6', E))
      expect(log.slice(3)).toEqual([expected])
    }
  })

  it('on a resume from another authority, delivers the new history once, its start’s own commit too', () => {
    const log: string[] = []
    const E = route(log)
    const A = new Node()
    const history = lane(E)
    establish(history, E, { start: NO_START, early: [], resuming: false, history: 'a' })
    for (const i of [1, 2]) E.offer(history, A.commit(`x${i}`, E))
    // Another history whose start the lane never saw.
    const B = new Node()
    const y1 = B.commit('y1', E)
    establish(history, E, { start: B.start(), early: [y1], resuming: true, history: 'b' })
    E.offer(history, y1)
    E.offer(history, B.commit('y2', E))
    expect(log).toEqual(['x1', 'x2', 'y1 rewound', 'y2'])
  })

  it('on a resume, goes on from a start ahead, at a place it knows, and at a start it doesn’t', () => {
    const log: string[] = []
    const E = route(log)
    const A = new Node()
    const history = lane(E)
    establish(history, E, { start: NO_START, early: [], resuming: false, history: 'a' })
    const [x1, x2, x3] = [A.commit('x1', E), A.commit('x2', E), A.commit('x3', E)]
    for (const frame of [x1, x2, x3]) E.offer(history, frame)
    for (const i of [4, 5]) A.commit(`x${i}`, E)
    establish(history, E, { start: A.start(), early: [], resuming: true, history: 'a' })
    expect(log.slice(3)).toEqual([])

    // A rollback to a place it delivered: the next frame has the route read.
    const B = Object.assign(new Node(), { place: 3, last: x3.id })
    establish(history, E, { start: B.start(), early: [], resuming: true, history: 'a' })
    expect(log.slice(3)).toEqual([])
    E.offer(history, B.commit('y4', E))
    E.read(history, B.start())
    expect(log.slice(3)).toEqual(['forked y4', 'y4'])

    // A start it never saw, below what it delivered.
    const C = new Node()
    for (const name of ['z1', 'z2']) C.commit(name, E)
    establish(history, E, { start: C.start(), early: [], resuming: true, history: 'a' })
    E.offer(history, C.commit('z3', E))
    expect(log.slice(5)).toEqual(['z3 rewound'])
  })
})
