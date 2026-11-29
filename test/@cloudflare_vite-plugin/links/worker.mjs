import { RpcTarget } from 'cloudflare:workers'
import { Telefunc } from 'telefunc/cloudflare'
import { Broadcast } from 'telefunc'
import { HolderGrants, liveLeases } from 'telefunc-source/wire-protocol/adapter/cloudflare/leases.ts'
import { withCloudflareSession } from 'telefunc-source/wire-protocol/adapter/cloudflare/session.ts'
import { CloudflareRoomDriver } from 'room-source/cloudflare/CloudflareRoomDriver.ts'
import { routeScope } from 'room-source/cloudflare/routes.ts'
import { encodeLaneKey } from 'room-source/backend/laneKey.ts'
import { hostedMembers, memberCellKey, memberLeaseCellKey, leaseCellKey } from 'room-source/server/store/cells.ts'
import { Room } from 'room-source/index.ts'

const hub = new Telefunc({ scale: BENCH_SCALE })
const counters = { opens: 0, unary: 0, disposed: 0, forwards: 0, deliveries: 0 }
const linkOpens = new Map()
const lane = { kind: 'binary', member: 'publisher', track: 'video' }
const roomId = 'video'
const inc = 'bench-inc'
const benchmarkKey = { p4: 'broadcast-4k', p64: 'broadcast-64k' }
const MiB = 1024 * 1024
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
  'relay-cross-region': Array(35).fill(MiB / 2),
  'stalled-relay': Array(70).fill(MiB / 2),
  'stalled-authority': Array(55).fill(MiB / 2),
  fanout: [16, 32 * MiB - 248],
  'worker-shared-large-lossy': [16, 32 * MiB - 512],
}
const stalled = new Set()
const delay = (ms) => new Promise((resolve) => setTimeout(resolve, ms))
const samples = new Map()
const probes = new Map()
const heldCalls = { relay: 0, authority: 0 }
let slowRoom = false
let slowStarted = 0
let slowUplink = false
const relayRooms = ['relay-a', 'relay-b']
let linked = false
async function stallDelivery(name, ms, deliver) {
  stalled.add(name)
  try {
    await delay(ms)
    return await deliver()
  } finally {
    stalled.delete(name)
  }
}

class MeasuredLink extends RpcTarget {
  constructor(read) {
    super()
    this.read = read
  }
  take(frame) {
    if (frame.kind === 'forward') counters.forwards++
    if (frame.kind === 'deliver') counters.deliveries++
    linked = true
    try {
      return this.read(frame)
    } finally {
      linked = false
    }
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
    const link = super.telefuncLink()
    return new MeasuredLink((frame) => {
      const name = this.ctx.id.name
      if (
        frame.kind === 'forward' &&
        frame.request.routes[0].key === 'stalled-relay' &&
        name?.startsWith('telefunc:broadcast:weur:')
      ) {
        heldCalls.relay++
        return stallDelivery(name, 2500, () => link.take(frame))
      }
      if (frame.kind === 'publish' && frame.request.key.startsWith('stalled-authority')) {
        heldCalls.authority++
        return stallDelivery(name, 2500, () => link.take(frame))
      }
      if (
        frame.kind === 'forward' &&
        ['session-38', 'relay-cross-region'].includes(frame.request.routes[0].key) &&
        name?.startsWith('telefunc:broadcast:wnam:')
      ) {
        return takeAfterDelay(150)
      }
      if (slowUplink && frame.kind === 'call' && frame.method === 'commitLane' && frame.args[3].byteLength === MiB) {
        return stallDelivery(name, 800, () => link.take(frame))
      }
      if (frame.kind === 'call' && frame.method === 'commitLane' && name?.startsWith('__telefunc_room__:budget-')) {
        if (frame.args[3].byteLength === 16) return takeAfterDelay(350)
      }
      if (frame.kind === 'deliver') {
        const { delivery } = frame
        const [route] = delivery.routes
        if (route.key === 'links-probe') return this.receiveProbe(delivery)
        if (route.key === 'relay-stream' && delivery.info.seq === 10) return takeAfterDelay(60)
        if (this.paceMs) return takeAfterDelay(this.paceMs)
        if (this.stallMs && delivery.info.seq === 1)
          return stallDelivery(this.ctx.id.name, this.stallMs, () => link.take(frame))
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
      return link.take(frame)

      async function takeAfterDelay(ms) {
        await delay(ms)
        return link.take(frame)
      }
    })
  }
  telefuncBroadcastPublish(request) {
    counters.unary++
    return super.telefuncBroadcastPublish(request)
  }
  telefuncBroadcastForward(request) {
    counters.unary++
    counters.forwards++
    return super.telefuncBroadcastForward(request)
  }
  telefuncBroadcastDeliver(request) {
    counters.unary++
    counters.deliveries++
    return super.telefuncBroadcastDeliver(request)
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
    if (name === 'peer-budget' || name === 'peer-backlog' || name.startsWith('slow-large-')) await delay(750)
    else if (name === 'peer-cursor' && info.seq === 1) await delay(575)
    else if ((info.seq === 1 && name.startsWith('slow-large')) || payload.byteLength >= MiB) await delay(350)
    return 0
  }
  async exercise(mode, peer) {
    const send = (name, seq, bytes, slot, fill = 0) =>
      this.links.send(
        { name },
        {
          kind: 'deliver',
          delivery: {
            routes: [{ key: 'links-probe', kind: 'binary' }],
            info: { seq, timestamp: Date.now() },
            payload: new Uint8Array(bytes).fill(fill),
          },
          slot,
        },
      )
    if (mode === 'renew') {
      return this.links.call({ name: '__telefunc_room__:' + roomId }, (stub) =>
        stub.telefuncDurableObjectCall('room', 'renewRoutes', [[]]),
      )
    }
    if (mode === 'killed') return send(peer, 1, 1024 * 1024)
    if (mode === 'after') return send(peer, 2, 1024)
    if (mode === 'ordinary-budget') {
      const answers = []
      for (let i = 0; i < 5; i++) {
        answers.push(send('slow-large-ordinary-' + i, 1, 16))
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
      this.getSession().broadcast.locate('weur')
      return withCloudflareSession(this.getSession(), async () => {
        const driver = this.room()
        const required = hostedMembers(lane.member)
        const commit = (roomId, bytes) => driver.commitLane({ roomId, inc, lane }, new Uint8Array(bytes), { required })
        const rooms = mixed ? ['budget-mixed'] : Array.from({ length: 4 }, (_, i) => 'budget-' + i)
        const first = rooms.map((roomId) => commit(roomId, 16))
        if (mixed) first.push(send('peer-budget-mixed', 1, MiB))
        const large = rooms.map((roomId) => commit(roomId, 20 * MiB))
        if (mixed) large.push(send('peer-budget-mixed', 2, 20 * MiB))
        const outcomes = Promise.allSettled(large)
        return {
          first: (await Promise.all(first)).map((receipt) => receipt.seq ?? receipt),
          kept: (await outcomes).filter(({ status }) => status === 'fulfilled').length,
          shed: (await outcomes).filter(queueBudgetRejection).length,
        }
      })
    }
    if (mode === 'large-siblings' || mode === 'large-budget') {
      const first = send(peer, 1, 16)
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
        send(fast, 2, 10 * 1024, 'cursor'),
        send(fast, 3, 200 * 1024, 'cursor'),
      ])
      await first
      return { answers, shed: (await backlog).filter(queueBudgetRejection).length }
    }
    if (mode === 'slots') {
      const reliable = send(peer, 2, 1024)
      const older = send(peer, 3, 1024, 'track')
      const sibling = send(peer, 4, 1024, 'other')
      const newest = send(peer, 5, 1024, 'track')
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
  unexpiredLeases() {
    const scope = routeScope(inc, encodeLaneKey(lane))
    const countAt = (now) => liveLeases(this.ctx.storage.sql, [scope], now, (holder) => holder).length
    const now = Date.now()
    return [countAt(now), countAt(now + 90_000)]
  }
  async releasedRouteDelivery() {
    const route = { key: 'released-route', kind: 'binary' }
    const member = this.getSession().broadcast
    const removal = Promise.withResolvers()
    member.subscribeLocal(route, { deliver() {} })(removal.promise)
    const take = () =>
      member.deliver({
        routes: [route],
        payload: new Uint8Array(),
        info: { seq: 1, timestamp: Date.now() },
        owed: true,
      })
    const withinLease = take()
    removal.resolve(true)
    await removal.promise
    return [withinLease, take()]
  }
  async joinDisposableRoom(roomId) {
    this.getSession().broadcast.locate('weur')
    return withCloudflareSession(this.getSession(), async () => {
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
    this.getSession().broadcast.locate(bucket)
    return withCloudflareSession(this.getSession(), async () => {
      const seqs = []
      samples.set(this.ctx.id.name + ':' + mode, seqs)
      const deliver = (body, { seq }) => {
        if (mode === 'room-copy' || mode === 'room-uplink') seqs.push([seq, body[0]])
        else if (mode === 'large-text') seqs.push([seq, body.length, body === 'x'.repeat(body.length)])
        else if (mode === 'large-binary') seqs.push([seq, body.byteLength, body.every((byte) => byte === 0xaa)])
        else seqs.push(seq)
      }
      if (mode === 'room-shared-relay') {
        const driver = this.room()
        await Promise.all(relayRooms.map(subscribe))
        async function subscribe(roomId) {
          const receive = (body) => seqs.push(body[0])
          await ready(driver.subscribe({ roomId, inc: roomId, lane }, { deliver: receive }))
        }
      } else if (mode.startsWith('room')) {
        track ??= mode.startsWith('room-pressure') || mode === 'room-cursor-pressure' ? this.ctx.id.name : lane.track
        const attempt = this.room().subscribe({ roomId, inc, lane: { ...lane, track } }, { deliver })
        await ready(attempt)
      } else if (mode === 'large-text') {
        await Broadcast.subscribe(mode, deliver).opened
      } else {
        await Broadcast.subscribeBinary(benchmarkKey[mode] ?? mode, deliver).opened
      }
    })
  }
  room() {
    return new CloudflareRoomDriver({ getNamespace: () => this.env.TelefuncDurableObject, locationFallback: 'weur' })
  }
  async publish(mode, count, size, hz) {
    this.getSession().broadcast.locate('weur')
    return withCloudflareSession(this.getSession(), async () => {
      const payload = new Uint8Array(size)
      const start = Date.now()
      const driver = this.room()
      const required = hostedMembers(lane.member)
      const publish =
        mode === 'room'
          ? () => driver.commitLane({ roomId, inc, lane }, payload, { lossy: true, required })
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
    this.getSession().broadcast.locate('weur')
    return withCloudflareSession(this.getSession(), async () => {
      if (mode.startsWith('room')) {
        const driver = this.room()
        const required = hostedMembers(lane.member)
        const commit = (payload) => driver.commitLane({ roomId, inc, lane }, payload, { required })
        if (mode === 'room-uplink') {
          const send = (value, bytes) => {
            const payload = new Uint8Array(bytes)
            payload[0] = value
            return driver.commitLane({ roomId, inc, lane }, payload, { required, lossy: true })
          }
          const [first, ...updates] = await Promise.allSettled([
            send(1, MiB),
            ...Array.from({ length: 35 }, (_, i) => send(i + 2, MiB / 2)),
          ])
          return {
            first,
            newest: updates.at(-1),
            rejected: updates.filter(({ status }) => status === 'rejected').length,
            dropped: updates.filter(({ value }) => value?.kind === 'dropped').length,
          }
        }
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
function ready(attempt) {
  return new Promise((resolve, reject) =>
    attempt.onStateChange((state, reason) => {
      if (state === 'ready') resolve()
      if (state === 'closed') reject(reason)
    }),
  )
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
      case '/publish': {
        const duration = await ns
          .getByName(id)
          .publish(mode, +url.searchParams.get('count'), +url.searchParams.get('size'), +url.searchParams.get('hz'))
        return Response.json(duration)
      }
      case '/regression': {
        const frameList = url.searchParams.get('frames')
        if (mode === 'room-shared-relay') {
          const driver = new CloudflareRoomDriver({ getNamespace: () => ns, locationFallback: 'weur' })
          const payload = new Uint8Array(url.searchParams.get('bytes') * 1)
          payload[0] = url.searchParams.get('value') * 1
          const result = await driver.commitLane({ roomId: id, inc: id, lane }, payload, {
            lossy: true,
            required: hostedMembers(lane.member),
          })
          return Response.json(result)
        }
        if (frameList !== null || mode === 'room-worker') {
          const frames = frameList === null ? Array(5).fill([lane.track, MiB, false]) : JSON.parse(frameList)
          const driver = new CloudflareRoomDriver({ getNamespace: () => ns, locationFallback: 'weur' })
          const required = hostedMembers(lane.member)
          const started = Date.now()
          const answers = frames.map(async ([key, bytes, lossy]) => {
            if (mode.startsWith('room')) {
              const payload = new Uint8Array(bytes)
              const receipt = await driver.commitLane({ roomId, inc, lane: { ...lane, track: key } }, payload, {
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
      case '/stalled':
        return Response.json(stalled.has(id))
      case '/join-for-alarm':
        await ns.getByName('join-probe').joinDisposableRoom(id)
        return Response.json(await ns.getByName('__telefunc_room__:' + id).nextAlarm())
      case '/lease-expiry':
        return Response.json(await ns.getByName(authorityId).unexpiredLeases())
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
      case '/pause-uplink':
        slowUplink = true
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
      case '/room': {
        const driver = new CloudflareRoomDriver({ getNamespace: () => ns, locationFallback: 'weur' })
        const target = url.searchParams.get('id') ?? roomId
        const incarnation = relayRooms.includes(target) ? target : inc
        await driver.compareExchangeHead(
          target,
          { form: 'absent' },
          {
            head: { rev: '1', currentInc: incarnation, state: 'open', config: new Uint8Array() },
          },
        )
        await driver.compareExchangeCells(target, incarnation, {
          expect: [],
          mutations: [
            { key: memberCellKey(lane.member), bytes: Uint8Array.of(1) },
            { key: memberLeaseCellKey(lane.member), bytes: new TextEncoder().encode('bench-lease') },
            { key: leaseCellKey('bench-lease'), bytes: Uint8Array.of(1), ttlMs: 120000 },
          ],
        })
        break
      }
    }
    return Response.json(true)
  },
}
