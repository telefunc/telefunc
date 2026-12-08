import { RpcTarget } from 'cloudflare:workers'
import { Telefunc } from 'telefunc/cloudflare'
import { Broadcast } from 'telefunc'
import { HolderGrants, currentCloudflareMember } from 'telefunc/__internal'
import { Room, RoomError } from '@telefunc/room'
import { getRoomPlane } from '@telefunc/room/backend'
import { carriedError } from '../../../packages/telefunc/dist/wire-protocol/adapter/cloudflare/transientRetry.js'

const sessionRequests = new WeakMap()
const sessionComplete = Symbol()
const hub = new Telefunc({
  scale: LINKS_SCALE,
  async context(request) {
    const run = sessionRequests.get(request)
    if (run === undefined) return {}
    await run()
    // The fixture runs in the adapter's session without sending a telefunction call.
    throw sessionComplete
  },
})
const counters = { opens: 0, unary: 0, disposed: 0, forwards: 0, deliveries: 0 }
const linkOpens = new Map()
const lane = { kind: 'binary', member: 'publisher', track: 'video' }
const roomId = 'video'
const inc = 'bench-inc'
// The lane tests seed a member and a lease so commits check that the publisher has a live holder.
const publisherCell = 'm:publisher'
const publisherLease = 'bench-lease'
const required = { keys: [publisherCell], beside: { of: 'm:', reference: 'ml:', target: 'session:' } }
const benchmarkKey = { p4: 'broadcast-4k', p64: 'broadcast-64k' }
const MiB = 1024 * 1024
// The first frame a receiver holds: larger than a link's small frames, so the large frames after it wait for its answer.
const HELD_BYTES = 128 * 1024
const burstSizes = {
  'relay-1-20': [MiB, 20 * MiB],
  'relay-10-10': [10 * MiB, 10 * MiB],
  'relay-10-9': [10 * MiB, 9 * MiB],
  'lossy-25': Array(25).fill(MiB / 16),
  'session-38': Array(38).fill(MiB / 2),
  'session-10': Array(10).fill(2 * MiB),
  'worker-38': Array(38).fill(MiB / 2),
  'worker-10': Array(10).fill(2 * MiB),
  'session-12': Array(12).fill(MiB),
  'session-5': Array(5).fill(MiB),
  'worker-lossy-5': Array(5).fill(MiB),
  'relay-stream': Array(60).fill(MiB / 2),
  'worker-stream': Array(60).fill(MiB / 2),
  'direct-stream': Array(65).fill(MiB / 2),
  'large-order': [16, 17 * MiB, 16],
  'large-order-publish': [2 * MiB, 17 * MiB, 16],
  'relay-reliable': Array(70).fill(MiB / 2),
  'relay-stalled': Array(70).fill(MiB / 2),
  'relay-cross-region': Array(35).fill(MiB / 2),
  'stalled-relay': Array(70).fill(MiB / 2),
  'stalled-authority': Array(55).fill(MiB / 2),
  fanout: [16, 32 * MiB - 248],
  'worker-shared-large-lossy': [16, 32 * MiB - 512],
}
const stalled = new Map()
const releaseDelivery = Promise.withResolvers()
let directReceiptSettled = false
const releaseAuthority = Promise.withResolvers()
const uplinkPaused = Promise.withResolvers()
const delay = (ms) => new Promise((resolve) => setTimeout(resolve, ms))
const samples = new Map()
const probes = new Map()
const heldCalls = { relay: 0, authority: 0 }
let slowRoom = false
let slowStarted = 0
const relayRooms = ['relay-a', 'relay-b']
let linked = false
async function stallDelivery(name, hold, deliver) {
  stalled.set(name, (stalled.get(name) ?? 0) + 1)
  try {
    await hold
    return await deliver()
  } finally {
    const remaining = stalled.get(name) - 1
    if (remaining === 0) stalled.delete(name)
    else stalled.set(name, remaining)
  }
}

class MeasuredLink extends RpcTarget {
  constructor(read) {
    super()
    this.read = read
  }
  /** Reads each frame of a take as `LinkEnd.take()` does, starting all in order and answering each apart. */
  take(frames) {
    return Promise.all(
      frames.map((frame) => {
        if (frame.kind === 'forward') counters.forwards++
        if (frame.kind === 'deliver') counters.deliveries++
        return this.read(frame)
      }),
    )
  }
  [Symbol.dispose]() {
    counters.disposed++
  }
}
export class TelefuncDurableObject extends hub.TelefuncDurableObject {
  telefuncLink() {
    const id = this.ctx.id.name
    linkOpens.set(id, (linkOpens.get(id) ?? 0) + 1)
    counters.opens++
    const end = super.telefuncLink()
    // A receiver starts frames in the order they came: one held here holds back those after it.
    let started = Promise.resolve()
    return new MeasuredLink((frame) => {
      const prior = started
      const start = Promise.withResolvers()
      started = start.promise
      const name = this.ctx.id.name
      if (
        frame.kind === 'forward' &&
        frame.request.routes[0].key === 'stalled-relay' &&
        name?.startsWith('telefunc:broadcast:weur:')
      ) {
        heldCalls.relay++
        return stallDelivery(name, delay(4800), () => take())
      }
      if (frame.kind === 'publish' && frame.request.key.startsWith('stalled-authority')) {
        heldCalls.authority++
        return stallDelivery(name, Promise.all([delay(6800), releaseAuthority.promise]), () => take())
      }
      if (
        frame.kind === 'forward' &&
        ['session-38', 'relay-cross-region'].includes(frame.request.routes[0].key) &&
        name?.startsWith('telefunc:broadcast:wnam:')
      ) {
        return takeAfterDelay(150)
      }
      if (frame.kind === 'call' && frame.method === 'commitLane') {
        const bytes = frame.args[3].byteLength
        if (name === '__telefunc_room__:room-uplink' && bytes >= MiB) {
          uplinkPaused.resolve()
          return takeAfterDelay(800)
        }
        if (name?.startsWith('__telefunc_room__:budget-') && bytes === HELD_BYTES) return takeAfterDelay(350)
      }
      if (frame.kind === 'deliver') {
        const { delivery } = frame
        const [route] = delivery.routes
        if (this.serveMs && delivery.slot !== undefined) return this.serveInTurn(() => take())
        if (route.key === 'links-probe') return answered(() => this.receiveProbe(delivery))
        if (route.key === 'relay-stream' && delivery.info.seq === 10) return takeAfterDelay(60)
        if (this.paceMs) return takeAfterDelay(this.paceMs)
        if (this.stallMs && delivery.info.seq === 1) {
          const hold = route.key === 'direct-reliable' ? releaseDelivery.promise : delay(this.stallMs)
          return stallDelivery(name, hold, () => take())
        }
        if (
          slowRoom &&
          delivery.slot !== undefined &&
          route.key.startsWith('__telefunc_room__:') &&
          delivery.info.seq === 1
        ) {
          slowStarted++
          return takeAfterDelay(350)
        }
      }
      return take()

      async function takeAfterDelay(ms) {
        await delay(ms)
        return take()
      }

      async function take() {
        await prior
        start.resolve()
        linked = true
        let answers
        try {
          answers = end.take([frame])
        } finally {
          linked = false
        }
        return (await answers)[0]
      }

      async function answered(receive) {
        await prior
        start.resolve()
        try {
          return { ok: true, value: await receive() }
        } catch (error) {
          return { ok: false, error: carriedError(error) }
        }
      }
    })
  }
  /** Serves a lossy delivery once those before it were served, `serveMs` each: a receiver slower than its sender. */
  async serveInTurn(take) {
    const previous = this.serving
    const served = Promise.withResolvers()
    this.serving = served.promise
    await previous
    await delay(this.serveMs)
    served.resolve()
    return take()
  }
  telefuncDurableObjectCall(name, method, args) {
    if (!linked) counters.unary++
    return super.telefuncDurableObjectCall(name, method, args)
  }
  async receiveProbe({ info, payload }) {
    const name = this.ctx.id.name
    let history = probes.get(name)
    if (history === undefined) {
      history = []
      probes.set(name, history)
    }
    history.push(info.seq)
    if (
      name === 'slow-large' &&
      info.seq === 2 &&
      (payload.byteLength !== 17 * MiB || !payload.every((byte) => byte === 0xaa))
    ) {
      throw new Error('Large delivery arrived corrupted')
    }
    if (name === 'peer-budget' || name === 'peer-backlog' || name.startsWith('slow-large-')) await delay(2250)
    else if (name === 'peer-cursor' && info.seq === 1) await delay(2075)
    else if ((info.seq === 1 && name.startsWith('slow-large')) || payload.byteLength >= MiB) await delay(350)
    return 0
  }
  exercise(mode, peer) {
    return this.inSession('weur', () => exerciseLinks(mode, peer))
  }
  async inSession(bucket, run) {
    const request = new Request('http://links.test/_telefunc', {
      method: 'POST',
      headers: {
        'x-telefunc-shard': this.ctx.id.name,
        'x-telefunc-broadcast-bucket': bucket,
      },
    })
    let result
    sessionRequests.set(request, async function runTest() {
      result = await run()
    })
    try {
      await super.fetch(request)
    } catch (error) {
      if (error === sessionComplete) return result
      throw error
    }
    throw new Error('Test request did not enter the Telefunc session')
  }
  async releaseRetryCount() {
    const clock = Date.now
    let attempts = 0
    try {
      await new HolderGrants().removeUntilDone(
        () => {
          attempts++
          Date.now = () => clock() + 101_000
          return Promise.reject(Object.assign(new Error('Test: release authority unavailable'), { retryable: true }))
        },
        () => 0,
      )
      await delay(200)
      return attempts
    } finally {
      Date.now = clock
    }
  }
  async leaseExpiry() {
    const laneKey = 'binary:publisher:video'
    const scope = JSON.stringify([inc, laneKey])
    const { holder, lease, bucket } = this.ctx.storage.sql
      .exec('SELECT holder, lease, bucket FROM telefunc_lease WHERE scope = ?', scope)
      .one()
    const route = { roomId, inc, laneKey, sessionDoId: holder, leaseId: lease, bucket }
    const renew = () => this.telefuncDurableObjectCall('room', 'renewRoutes', [[route]])
    const before = await renew()
    const clock = Date.now
    const deadline = clock() + 90_000
    try {
      Date.now = () => deadline
      return [...before, ...(await renew())]
    } finally {
      Date.now = clock
    }
  }
  releasedRouteDelivery() {
    return this.inSession('weur', async () => {
      const route = { key: 'released-route', kind: 'binary' }
      const member = currentCloudflareMember()
      const release = member.subscribeLocal(route, { deliver() {} })
      release()
      const link = super.telefuncLink()
      const take = async () => {
        const [answer] = await link.take([
          {
            kind: 'deliver',
            delivery: { routes: [route], payload: new Uint8Array(), info: { seq: 1, timestamp: 0 }, owed: true },
          },
        ])
        if (!answer.ok) throw answer.error.error
        return answer.value
      }
      const withinLease = await take()
      const clock = Date.now
      try {
        Date.now = () => clock() + 90_000
        return [withinLease, await take()]
      } finally {
        Date.now = clock
      }
    })
  }
  joinDisposableRoom(roomId) {
    return this.inSession('weur', async () => {
      const room = await Room.create(roomId)
      await room.join()
    })
  }
  async nextAlarm() {
    return (await this.ctx.storage.getAlarm()) - Date.now()
  }
  stats() {
    const { count } = this.ctx.storage.sql.exec('SELECT total_changes() AS count').one()
    return count
  }
  stop() {
    return this.ctx.abort()
  }
  async receiver(bucket, mode, stallMs, paceMs, track) {
    this.stallMs = stallMs
    this.paceMs = paceMs
    return this.inSession(bucket, async () => {
      const seqs = []
      samples.set(this.ctx.id.name + ':' + mode, seqs)
      const deliver = (body, { seq }) => {
        if (mode === 'room-copy') seqs.push([seq, body[0]])
        else if (mode === 'large-text') seqs.push([seq, body.length, body === 'x'.repeat(body.length)])
        else if (mode === 'large-binary') seqs.push([seq, body.byteLength, body.every((byte) => byte === 0xaa)])
        else seqs.push(seq)
      }
      if (mode === 'room-shared-relay') {
        const plane = getRoomPlane()
        await Promise.all(
          relayRooms.map(
            (roomId) => plane.subscribeLane(roomId, roomId, lane, (body) => seqs.push([roomId, body[0]])).ready,
          ),
        )
      } else if (mode.startsWith('room')) {
        track ??= mode.startsWith('room-pressure') || mode === 'room-cursor-pressure' ? this.ctx.id.name : lane.track
        await getRoomPlane().subscribeLane(roomId, inc, { ...lane, track }, deliver).ready
      } else if (mode === 'large-text') {
        await Broadcast.subscribe(mode, deliver).opened
      } else {
        await Broadcast.subscribeBinary(benchmarkKey[mode] ?? mode, deliver).opened
      }
    })
  }
  /** Records each cursor position of `mode` it gets, with its lag, serving each lossy delivery for `serveMs`. */
  async floodReceiver(mode, serveMs) {
    this.serveMs = serveMs
    return this.inSession('weur', async () => {
      const positions = []
      samples.set(this.ctx.id.name + ':' + mode, positions)
      const record = ({ i, t }) => positions.push([i, Date.now() - t])
      if (mode.startsWith('room')) (await Room.getOrCreate(mode)).subscribe(record, { track: 'cursor' })
      else await Broadcast.subscribe(mode, record).opened
    })
  }
  /** Publishes `count` cursor positions of `mode` at `hz`, or at once at 0, as an app does with no cap of its own, once
   *  `receiver` got a first position. */
  flood(mode, receiver, count, hz) {
    return this.inSession('weur', async () => {
      const me = mode.startsWith('room') ? await (await Room.getOrCreate(mode)).join() : null
      const publish = (position) =>
        me === null
          ? Broadcast.publish(mode, position, { lossy: true })
          : me.publish(position, { track: 'cursor', lossy: true })
      const received = () => samples.get(receiver + ':' + mode) ?? []
      while (received().length === 0) {
        await publish({ i: -1, t: Date.now() })
        await delay(25)
      }
      const start = Date.now()
      const answers = []
      for (let i = 0; i < count; i++) {
        const remaining = hz > 0 ? (i * 1000) / hz - (Date.now() - start) : 0
        if (remaining > 0) await delay(remaining)
        answers.push(publish({ i, t: Date.now() }))
      }
      const rejected = (await Promise.allSettled(answers)).filter(({ status }) => status === 'rejected')
      return { elapsed: Date.now() - start, rejected: rejected.map(({ reason }) => String(reason)) }
    })
  }
  async publish(mode, count, size, hz) {
    return this.inSession('weur', async () => {
      const payload = new Uint8Array(size)
      const start = Date.now()
      const store = getRoomPlane().direct
      const publish =
        mode === 'room'
          ? () => store.commitLane({ roomId, inc, lane }, payload, { lossy: true, required })
          : () => Broadcast.publishBinary(benchmarkKey[mode], payload)
      let first
      let last
      const batch = []
      for (let i = 0; i < count; i++) {
        if (hz > 0) {
          const remaining = (i * 1000) / hz - (Date.now() - start)
          if (remaining > 0) await delay(remaining)
        }
        batch.push(publish())
        if (batch.length === 16 || i === count - 1) {
          const orders = await Promise.all(batch)
          first ??= orders[0]?.seq
          last = orders.at(-1)?.seq
          batch.length = 0
        }
      }
      return { elapsed: Date.now() - start, first, last }
    })
  }
  async regression(mode) {
    return this.inSession('weur', async () => {
      if (mode === 'room-uplink') {
        const room = await Room.create(mode)
        const hooks = []
        Room.guard(room, { onAfterPublish: (_from, payload, info) => hooks.push({ ...info, value: payload[0] }) })
        const participant = await room.join()
        const send = async (value, bytes) => {
          const payload = new Uint8Array(bytes)
          payload[0] = value
          try {
            return await participant.publishBinary(payload, { track: 'video', lossy: true })
          } catch (error) {
            if (error instanceof RoomError) return error.code
            throw error
          }
        }
        const first = send(1, MiB)
        await Promise.race([uplinkPaused.promise, first])
        const answers = await Promise.all([first, ...Array.from({ length: 35 }, (_, i) => send(i + 2, MiB / 2))])
        return { answers, hooks }
      }
      if (mode.startsWith('room')) {
        const store = getRoomPlane().direct
        const commit = (payload) => store.commitLane({ roomId, inc, lane }, payload, { required })
        if (mode === 'room-copy') {
          const first = commit(new Uint8Array(MiB).fill(0x11))
          const reusable = new Uint8Array(4096).fill(0xaa)
          const second = commit(reusable)
          reusable.fill(0xbb)
          structuredClone(reusable.buffer, { transfer: [reusable.buffer] })
          return (await Promise.all([first, second])).map(({ seq }) => seq)
        }
        const payload = new Uint8Array(MiB / 2)
        const accepted = []
        for (let i = 0; i < 38; i++) {
          accepted.push((await commit(payload)).seq)
        }
        return accepted
      }
      if (mode === 'large-text') {
        return (await Promise.all([Broadcast.publish(mode, 'x'), Broadcast.publish(mode, 'x'.repeat(8.5 * MiB))])).map(
          ({ seq }) => seq,
        )
      }
      if (mode === 'large-binary') {
        return (
          await Promise.all([
            Broadcast.publishBinary(mode, new Uint8Array(16).fill(0xaa)),
            Broadcast.publishBinary(mode, new Uint8Array(17 * MiB).fill(0xaa)),
          ])
        ).map(({ seq }) => seq)
      }
      return publishBurst(mode)
    })
  }
}
async function exerciseLinks(mode, peer) {
  const { links } = currentCloudflareMember()
  const send = (name, seq, bytes, slot, fill = 0) =>
    links.send(
      { name },
      {
        kind: 'deliver',
        delivery: {
          routes: [{ key: 'links-probe', kind: 'binary' }],
          info: { seq, timestamp: Date.now() },
          payload: new Uint8Array(bytes).fill(fill),
        },
      },
      { slot },
    )
  if (mode === 'renew') {
    return links.call({ name: '__telefunc_room__:' + roomId }, (stub) =>
      stub.telefuncDurableObjectCall('room', 'renewRoutes', [[]]),
    )
  }
  if (mode === 'killed') return send(peer, 1, 1024 * 1024)
  if (mode === 'after') return send(peer, 2, 1024)
  if (mode === 'ordinary-budget') {
    const answers = []
    for (let i = 0; i < 5; i++) {
      answers.push(send('slow-large-ordinary-' + i, 1, HELD_BYTES))
      answers.push(send('slow-large-ordinary-' + i, 2, 15 * MiB))
    }
    const slow = Promise.allSettled(answers)
    const immediate = (await Promise.all(answers.map(alreadyShed))).filter(Boolean).length
    await Promise.all([send('fast-ordinary', 1, 1024), send('fast-ordinary', 2, 1024)])
    const shed = (await slow).filter(queueBudgetRejection).length
    return { immediate, shed }

    async function alreadyShed(answer) {
      try {
        await Promise.race([answer, undefined])
        return false
      } catch (reason) {
        return queueBudgetRejection({ status: 'rejected', reason })
      }
    }
  }
  if (mode === 'room-call-budget' || mode === 'room-mixed-call-budget') {
    const mixed = mode === 'room-mixed-call-budget'
    const store = getRoomPlane().direct
    const commit = (roomId, bytes) => store.commitLane({ roomId, inc, lane }, new Uint8Array(bytes), { required })
    const rooms = mixed ? ['budget-mixed'] : Array.from({ length: 4 }, (_, i) => 'budget-' + i)
    const first = rooms.map((roomId) => commit(roomId, HELD_BYTES))
    if (mixed) first.push(send('peer-budget-mixed', 1, MiB))
    const large = rooms.map((roomId) => commit(roomId, 20 * MiB))
    if (mixed) large.push(send('peer-budget-mixed', 2, 20 * MiB))
    const outcomes = Promise.allSettled(large)
    return {
      first: (await Promise.all(first)).map((receipt) => receipt.seq ?? receipt),
      kept: (await outcomes).filter(({ status }) => status === 'fulfilled').length,
      shed: (await outcomes).filter(queueBudgetRejection).length,
    }
  }
  if (mode === 'large-siblings' || mode === 'large-budget') {
    const first = send(peer, 1, HELD_BYTES)
    const large = send(peer, 2, 17 * MiB, undefined, 0xaa)
    if (mode === 'large-budget') {
      const [, ...queued] = await Promise.allSettled([first, large, send(peer, 3, 1024)])
      return queued.filter(queueBudgetRejection).length
    }
    return Promise.all([
      first,
      large,
      send('fast-sib', 1, MiB),
      send('fast-sib', 2, 1024),
      send('fast-sib', 3, 1024),
      send('fast-lossy', 1, MiB),
      send('fast-lossy', 2, 1024, 'cursor'),
    ])
  }
  const first = send(peer, 1, 1024 * 1024)
  if (mode === 'budget-slots') {
    const backlog = Promise.allSettled(
      Array.from({ length: 32 }, (_, i) => send(peer, i + 2, i < 31 ? MiB / 2 : 400 * 1024)),
    )
    await delay(10)
    const fast = 'peer-cursor'
    const answers = await Promise.all([
      send(fast, 1, MiB),
      send(fast, 2, HELD_BYTES, 'cursor'),
      send(fast, 3, 200 * 1024, 'cursor'),
    ])
    await first
    return { answers, shed: (await backlog).filter(queueBudgetRejection).length }
  }
  if (mode === 'slots') {
    const reliable = send(peer, 2, HELD_BYTES)
    const older = send(peer, 3, HELD_BYTES, 'track')
    const sibling = send(peer, 4, HELD_BYTES, 'other')
    const newest = send(peer, 5, HELD_BYTES, 'track')
    const answers = await Promise.all([first, reliable, older, sibling, newest])
    return answers
  }
  const sibling = send('peer-sibling', 1, 1024)
  const queued = Array.from({ length: 32 }, (_, i) => send(peer, i + 2, 512 * 1024))
  const nextSibling = send('peer-sibling', 2, 1024)
  const [result] = await Promise.all([
    Promise.allSettled(queued),
    Promise.allSettled([first]),
    Promise.all([sibling, nextSibling]),
  ])
  return result.filter(queueBudgetRejection).length
}

async function publishBurst(mode) {
  const lossy = mode.endsWith('-lossy') || mode === 'lossy-25' || mode === 'worker-lossy-5'
  const sizes = burstSizes[mode] ?? [MiB, ...Array(11).fill(MiB / 16)]
  const keys = mode === 'stalled-authority' ? [mode, mode + '-second'] : [mode]
  const started = Date.now()
  return Promise.all(keys.flatMap((key) => sizes.map((bytes) => publishBinary(key, bytes, lossy, started))))
}

async function publishBinary(key, bytes, lossy, started) {
  try {
    return (await Broadcast.publishBinary(key, new Uint8Array(bytes), { lossy })).seq
  } catch (error) {
    return { error: error.message, cause: error.cause?.message, elapsed: Date.now() - started }
  } finally {
    if (key === 'direct-reliable' && bytes === MiB) directReceiptSettled = true
  }
}

function queueBudgetRejection({ status, reason }) {
  return status === 'rejected' && String(reason).includes('queue budget')
}

export default {
  async fetch(request, env) {
    const url = new URL(request.url)
    const ns = env.TelefuncDurableObject
    const id = url.searchParams.get('id') ?? 'publisher'
    const mode = url.searchParams.get('mode') ?? 'p4'
    const authorityId =
      mode === 'room' ? '__telefunc_room__:' + roomId : 'telefunc:broadcast:authority:' + benchmarkKey[mode]
    switch (url.pathname) {
      case '/receiver':
        await ns
          .getByName(id)
          .receiver(
            url.searchParams.get('bucket'),
            mode,
            +url.searchParams.get('stall'),
            +url.searchParams.get('pace'),
            url.searchParams.get('track') ?? undefined,
          )
        break
      case '/flood-receiver':
        await ns.getByName(id).floodReceiver(mode, +url.searchParams.get('serve'))
        break
      case '/flood':
        return Response.json(
          await ns
            .getByName('flood-publisher')
            .flood(mode, id, +url.searchParams.get('count'), +url.searchParams.get('hz')),
        )
      case '/publish': {
        const duration = await ns
          .getByName(id)
          .publish(mode, +url.searchParams.get('count'), +url.searchParams.get('size'), +url.searchParams.get('hz'))
        return Response.json(duration)
      }
      case '/regression': {
        const frameList = url.searchParams.get('frames')
        if (mode === 'room-shared-relay') {
          const store = getRoomPlane().direct
          const payload = new Uint8Array(Number(url.searchParams.get('bytes')))
          payload[0] = Number(url.searchParams.get('value'))
          const result = await store.commitLane({ roomId: id, inc: id, lane }, payload, {
            lossy: true,
            required,
          })
          return Response.json(result)
        }
        if (frameList !== null || mode === 'room-worker') {
          const frames = frameList === null ? Array(5).fill([lane.track, MiB, false]) : JSON.parse(frameList)
          const store = getRoomPlane().direct
          const started = Date.now()
          const answers = frames.map(async ([key, bytes, lossy]) => {
            if (mode.startsWith('room')) {
              const payload = new Uint8Array(bytes)
              const receipt = await store.commitLane({ roomId, inc, lane: { ...lane, track: key } }, payload, {
                required,
                lossy,
              })
              return receipt.seq
            }
            return publishBinary(key, bytes, lossy, started)
          })
          return Response.json(await Promise.all(answers))
        }
        return Response.json(
          await (mode.startsWith('worker-') || mode === 'fanout'
            ? publishBurst(mode)
            : ns.getByName(id).regression(mode)),
        )
      }
      case '/held-calls':
        return Response.json(heldCalls)
      case '/direct-receipt-settled':
        return Response.json(directReceiptSettled)
      case '/release-delivery':
        releaseDelivery.resolve()
        break
      case '/release-authority':
        releaseAuthority.resolve()
        break
      case '/stalled':
        return Response.json(stalled.has(id))
      case '/join-for-alarm':
        await ns.getByName('join-probe').joinDisposableRoom(id)
        return Response.json(await ns.getByName('__telefunc_room__:' + id).nextAlarm())
      case '/lease-expiry':
        return Response.json(await ns.getByName(authorityId).leaseExpiry())
      case '/release-retries':
        return Response.json(await ns.getByName(id).releaseRetryCount())
      case '/released-route':
        return Response.json(await ns.getByName(id).releasedRouteDelivery())
      case '/exercise':
        return Response.json(await ns.getByName(id).exercise(mode, url.searchParams.get('peer')))
      case '/probes':
        return Response.json(probes.get(id) ?? [])
      case '/pause-room':
        slowRoom = true
        break
      case '/slow-started':
        return Response.json(slowStarted)
      case '/counters':
        return Response.json(url.searchParams.has('id') ? (linkOpens.get(id) ?? 0) : counters)
      case '/receiver-stats':
        return Response.json(samples.get(id + ':' + mode) ?? [])
      case '/rows':
        return Response.json(await ns.getByName(authorityId).stats())
      case '/abort':
        try {
          await ns.getByName(id === 'authority' ? authorityId : id).stop()
        } catch {}
        break
      case '/control': {
        const store = getRoomPlane().direct
        const lane = { kind: 'control' }
        const result = url.searchParams.has('read')
          ? await store.reads.readLaneOrder(roomId, inc, lane)
          : await store.commitLane({ roomId, inc, lane }, Uint8Array.of(1))
        return Response.json(result?.seq ?? null)
      }
      case '/room': {
        const store = getRoomPlane().direct
        const target = url.searchParams.get('id') ?? roomId
        const incarnation = relayRooms.includes(target) ? target : inc
        await store.compareExchangeHead(
          target,
          { form: 'absent' },
          {
            head: { rev: '1', currentInc: incarnation, state: 'open', config: new Uint8Array() },
          },
        )
        await store.compareExchangeCells(target, incarnation, {
          expect: [],
          mutations: [
            { key: publisherCell, bytes: Uint8Array.of(1) },
            { key: 'ml:publisher', bytes: new TextEncoder().encode(publisherLease) },
            { key: 'session:' + publisherLease, bytes: Uint8Array.of(1), lapsesInMs: 120000 },
          ],
        })
        break
      }
    }
    return Response.json(true)
  },
}
