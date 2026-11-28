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
const lane = { kind: 'binary', member: 'publisher', track: 'video' }
const roomId = 'video'
const inc = 'bench-inc'
const benchmarkKey = { p4: 'broadcast-4k', p64: 'broadcast-64k' }
const delay = (ms) => new Promise((resolve) => setTimeout(resolve, ms))
const samples = new Map()
const probes = new Map()
let slowRoom = false
let slowStarted = 0
let linked = false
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
    counters.opens++
    const link = super.telefuncLink()
    return new MeasuredLink((frame) => {
      if (frame.kind === 'deliver') {
        const { delivery } = frame
        const [route] = delivery.routes
        if (route.key === 'links-probe') return this.receiveProbe(delivery)
        if (slowRoom && delivery.slot?.startsWith('binary:') && delivery.info.seq === 1) {
          slowStarted++
          return delay(350).then(() => link.take(frame))
        }
      }
      return link.take(frame)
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
    if (payload.byteLength >= 1024 * 1024) await delay(350)
    return 0
  }
  async exercise(mode, peer) {
    const send = (name, seq, bytes, slot) =>
      this.links.send(
        { name },
        {
          kind: 'deliver',
          delivery: {
            routes: [{ key: 'links-probe', kind: 'binary' }],
            info: { seq, timestamp: Date.now() },
            payload: new Uint8Array(bytes),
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
    const first = send(peer, 1, 1024 * 1024)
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
    return result.filter(({ status, reason }) => status === 'rejected' && String(reason).includes('queue budget'))
      .length
  }
  async releaseRetryCount() {
    const clock = Date.now
    let attempts = 0
    try {
      await new HolderGrants().removeUntilDone(
        () => {
          attempts++
          Date.now = () => clock() + 91_000
          return Promise.reject(new Error('Test: release authority unavailable'))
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
  releasedRouteDelivery() {
    const route = { key: 'released-route', kind: 'binary' }
    const member = this.session.broadcast
    member.subscribeLocal(route, { deliver() {} })()
    const take = () =>
      member.deliver({
        routes: [route],
        payload: new Uint8Array(),
        info: { seq: 1, timestamp: Date.now() },
        owed: true,
      })
    const withinLease = take()
    const clock = Date.now
    try {
      Date.now = () => clock() + 90_000
      return [withinLease, take()]
    } finally {
      Date.now = clock
    }
  }
  async joinDisposableRoom(roomId) {
    this.session.broadcast.locate('weur')
    return withCloudflareSession(this.session, async () => {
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
  async receiver(bucket, mode) {
    this.session.broadcast.locate(bucket)
    return withCloudflareSession(this.session, async () => {
      const seqs = []
      samples.set(this.ctx.id.name + ':' + mode, seqs)
      const deliver = (_body, { seq }) => seqs.push(seq)
      if (mode === 'room') {
        const attempt = this.room().subscribe({ roomId, inc, lane }, { deliver })
        await new Promise((resolve, reject) =>
          attempt.onStateChange((state, reason) => {
            if (state === 'ready') resolve()
            if (state === 'closed') reject(reason)
          }),
        )
      } else {
        await Broadcast.subscribeBinary(benchmarkKey[mode], deliver).opened
      }
    })
  }
  room() {
    return new CloudflareRoomDriver({ getNamespace: () => this.env.TelefuncDurableObject, locationFallback: 'weur' })
  }
  async publish(mode, count, size, hz) {
    this.session.broadcast.locate('weur')
    return withCloudflareSession(this.session, async () => {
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
        await ns.getByName(id).receiver(url.searchParams.get('bucket'), mode)
        break
      case '/publish': {
        const duration = await ns
          .getByName(id)
          .publish(mode, +url.searchParams.get('count'), +url.searchParams.get('size'), +url.searchParams.get('hz'))
        return Response.json(duration)
      }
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
      case '/slow-started':
        return Response.json(slowStarted)
      case '/counters':
        return Response.json(counters)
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
        await driver.compareExchangeHead(
          roomId,
          { form: 'absent' },
          {
            head: { rev: '1', currentInc: inc, state: 'open', config: new Uint8Array() },
          },
        )
        await driver.compareExchangeCells(roomId, inc, {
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
