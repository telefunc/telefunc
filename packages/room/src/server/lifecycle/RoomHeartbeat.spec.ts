import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'
import { getRoomPlane } from '../../backend/plane.js'
import { RoomModel } from '../../shared/RoomModel.js'
import { DemandExchange } from '../lanes/DemandExchange.js'
import { LanePlan } from '../lanes/LanePlan.js'
import { PresenceExchange } from '../lanes/PresenceExchange.js'
import { encodeRoomRecord } from '../lanes/lanes.js'
import { PageIndex } from '../lanes/PageIndex.js'
import { PublishedTracks } from '../lanes/PublishedTracks.js'
import { RoomDemand } from '../lanes/RoomDemand.js'
import type { RoomIncarnation } from '../common/protocol.js'
import { holdViews, renewLease } from '../store/lease.js'
import { RoomLease } from '../store/RoomLease.js'
import { AuthoritySync, type AuthorityChange } from './AuthoritySync.js'
import { newRoomHold } from './hold.js'
import { RoomHeartbeat } from './RoomHeartbeat.js'
import { RoomHosting } from './RoomHosting.js'
import { RosterStream } from './RosterStream.js'

/** A server's view of room `incarnation` with no members, its parts wired as `RoomReplica` wires them: a part's spec
 *  drives the others through their own state, or a spy on their class. `applyControl` hears what the authority sync
 *  hands its replica. */
function replicaParts(incarnation: RoomIncarnation, applyControl: (change: AuthorityChange) => void = () => {}) {
  const owner = { onMemberLeft() {}, onMemberMeta() {}, laneDelivered() {}, laneEvent() {}, applyControl }
  const model = new RoomModel({ roomId: incarnation.id, meta: [], seed: [], metaSeq: 0, owner })
  const incomingDemand = new RoomDemand({ ownedMembers: new Map(), publishedTracks: new PublishedTracks() })
  const demandExchange = new DemandExchange({ incarnation, incomingDemand })
  const { outgoingDemand } = demandExchange
  const presenceExchange = new PresenceExchange({ incarnation, model, instance: outgoingDemand.instance })
  const pages = new PageIndex({ model })
  const roles = { observed: false, listened: false, presenceListened: false, tailHeld: false, owned: new Map() }
  const lanePlan = new LanePlan({
    owner,
    roles,
    incarnation,
    model,
    outgoingDemand,
    demandExchange,
    presenceExchange,
    pages,
  })
  const roster = new RosterStream({ model, clients: new Set() })
  const authority = new AuthoritySync({ owner, incarnation, roster, model, lanePlan })
  const hosting = new RoomHosting({ incarnation })
  return { model, lanePlan, outgoingDemand, demandExchange, authority, hosting }
}

/** A room in the memory store that a page's view holds, and the heartbeat of the server whose lease holds it. */
async function heldRoom() {
  const room: RoomIncarnation = {
    id: `lobby-${crypto.randomUUID()}`,
    inc: crypto.randomUUID(),
    hold: { emptyTimeout: 20_000, departureTimeout: 20_000 },
  }
  const plane = getRoomPlane()
  const config = encodeRoomRecord({ meta: {}, inc: room.inc, hold: room.hold })
  await plane.direct.compareExchangeHead(
    room.id,
    { form: 'absent' },
    { head: { rev: crypto.randomUUID(), currentInc: room.inc, state: 'open', config }, ...newRoomHold(room.hold) },
  )
  const lease = new RoomLease()
  await holdViews(plane.direct, room, lease, ['page'])
  const { model, lanePlan, outgoingDemand, demandExchange, authority, hosting } = replicaParts(room)
  // The view's lanes follow the room, and its hosting renews the lease that holds the page's view.
  vi.spyOn(LanePlan.prototype, 'observing', 'get').mockReturnValue(true)
  vi.spyOn(RoomHosting.prototype, 'maintain').mockImplementation(async () => {
    await renewLease(plane.direct, room, lease)
  })
  vi.spyOn(AuthoritySync.prototype, 'reconcileMeta').mockImplementation(() => plane.direct.reads.readHead(room.id))
  const checkCoverage = vi.spyOn(AuthoritySync.prototype, 'checkCoverage').mockResolvedValue()
  const heartbeat = new RoomHeartbeat({
    hosting,
    incarnation: room,
    model,
    lanePlan,
    outgoingDemand,
    demandExchange,
    authority,
  })
  heartbeat.update()
  const stop = () => {
    model.closed = true
    heartbeat.update()
  }
  return { room, checkCoverage, stop }
}

describe('RoomHeartbeat', () => {
  beforeEach(() => {
    vi.useFakeTimers({ toFake: ['setInterval', 'clearInterval', 'Date'] })
    vi.spyOn(console, 'error').mockImplementation(() => {})
  })
  afterEach(() => {
    vi.useRealTimers()
    vi.restoreAllMocks()
  })

  it('leaves a view as it closed when the room closes during a coverage check', async () => {
    const { room, stop, checkCoverage } = await heldRoom()
    // This test's own sync, which checks coverage itself; its lanes hold the control subscription.
    checkCoverage.mockRestore()
    const applyControl = vi.fn()
    const { model, authority } = replicaParts(room, applyControl)
    vi.spyOn(LanePlan.prototype, 'controlEstablished', 'get').mockReturnValue(true)
    vi.spyOn(LanePlan.prototype, 'replan').mockResolvedValue()
    vi.spyOn(RosterStream.prototype, 'reconcile').mockResolvedValue(true)
    authority.controlDelivered({ seq: 1, timestamp: 0 })
    // The close dropped the room's lanes, and its closed frame reaches the view while the check reads the control lane.
    await getRoomPlane().direct.dropIncarnation(room.id, room.inc)
    const check = authority.checkCoverage()
    model.closed = true
    await check
    expect(applyControl).not.toHaveBeenCalled()
    stop()
  })
})
