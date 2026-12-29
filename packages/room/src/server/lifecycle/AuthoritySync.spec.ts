import { afterEach, describe, expect, it, vi } from 'vitest'
import { getRoomPlane } from '../../backend/plane.js'
import { RoomModel } from '../../shared/RoomModel.js'
import { Slice } from '../../shared/Slice.js'
import { DemandExchange } from '../lanes/DemandExchange.js'
import { LanePlan } from '../lanes/LanePlan.js'
import { PresenceExchange } from '../lanes/PresenceExchange.js'
import { encodeRoomRecord } from '../lanes/lanes.js'
import { PageIndex } from '../lanes/PageIndex.js'
import { PublishedTracks } from '../lanes/PublishedTracks.js'
import { RoomDemand } from '../lanes/RoomDemand.js'
import type { RoomIncarnation } from '../common/protocol.js'
import { AuthoritySync, type AuthorityChange } from './AuthoritySync.js'
import { newRoomHold } from './hold.js'
import { RosterStream } from './RosterStream.js'

/** A server's view of room `incarnation` with no members, or whose roster isn't read yet (`seed: null`), its parts
 *  wired as `RoomReplica` wires them. `applyControl` hears what the authority sync hands its replica. */
function replicaParts(incarnation: RoomIncarnation, seed: [] | null, applyControl: (change: AuthorityChange) => void) {
  const owner = {
    onMemberLeft() {},
    onMemberMeta() {},
    laneDelivered() {},
    laneEvent() {},
    applyControl,
    heldSenders: () => undefined,
    needsRosterRead: () => false,
    deliverMissed: () => true,
  }
  const model = new RoomModel({ roomId: incarnation.id, meta: [], seed, metaSeq: 0, owner })
  const incomingDemand = new RoomDemand({ ownedMembers: new Map(), publishedTracks: new PublishedTracks() })
  const demandExchange = new DemandExchange({ incarnation, incomingDemand, onFailed: () => {} })
  const presenceExchange = new PresenceExchange({
    incarnation,
    model,
    instance: demandExchange.outgoingDemand.instance,
  })
  const pages = new PageIndex({ model })
  const roles = {
    observed: false,
    listened: false,
    presenceListened: false,
    tailHeld: false,
    owned: new Map(),
  }
  const lanePlan = new LanePlan({
    owner,
    roles,
    incarnation,
    model,
    demandExchange,
    presenceExchange,
    pages,
  })
  const roster = new RosterStream({ model, clients: new Set() })
  const authority = new AuthoritySync({ owner, incarnation, roster, model, lanePlan })
  return { model, authority }
}

async function openRoom(): Promise<RoomIncarnation> {
  const room: RoomIncarnation = {
    id: `lobby-${crypto.randomUUID()}`,
    inc: crypto.randomUUID(),
    hold: { emptyTimeout: 20_000, departureTimeout: 20_000 },
  }
  const config = encodeRoomRecord({ meta: {}, inc: room.inc, hold: room.hold })
  await getRoomPlane().direct.compareExchangeHead(
    room.id,
    { form: 'absent' },
    { head: { rev: crypto.randomUUID(), currentInc: room.inc, state: 'open', config }, ...newRoomHold(room.hold) },
  )
  return room
}

describe('AuthoritySync', () => {
  afterEach(() => {
    vi.restoreAllMocks()
  })

  it('reads the roster again when a check finds the control lane past the read under way', async () => {
    const room = await openRoom()
    const { authority } = replicaParts(room, null, vi.fn())
    vi.spyOn(LanePlan.prototype, 'replan').mockResolvedValue()
    const read = vi.spyOn(RosterStream.prototype, 'reconcile')
    const first = authority.refreshMembers()
    // Somebody joined after that read: seq 1, which came before this server's subscription.
    await authority.checkCoverage(1, authority.coveredSeq)
    await first
    expect(read).toHaveBeenCalledTimes(2)
  })

  it('leaves a view as it closed when the room closes during a coverage check', async () => {
    const room = await openRoom()
    const applyControl = vi.fn()
    const { model, authority } = replicaParts(room, [], applyControl)
    // The view's lanes hold the control subscription.
    vi.spyOn(LanePlan.prototype, 'controlEstablished', 'get').mockReturnValue(true)
    vi.spyOn(LanePlan.prototype, 'replan').mockResolvedValue()
    vi.spyOn(RosterStream.prototype, 'reconcile').mockResolvedValue(true)
    authority.controlDelivered({ seq: 1, timestamp: 0 })
    // The close dropped the room's lanes, and its closed frame reaches the view while the check reads the control lane.
    await getRoomPlane().direct.dropIncarnation(room.id, room.inc)
    const check = authority.catchUpMembers()
    model.applyClosed()
    await check
    expect(applyControl).not.toHaveBeenCalled()
  })

  it("keeps a member's meta change that comes while a roster is merged in steps, after the member's own step", async () => {
    const { model } = replicaParts(await openRoom(), [], vi.fn())
    // Each step takes a turn of its own, as in a large room.
    vi.spyOn(Slice.prototype, 'over', 'get').mockReturnValue(true)
    const members = ['ana', 'bob'].map((id) => ({ id, meta: {}, joinedAt: 0, metaSeq: 0 }))
    const merged = model.reconcileRoster({ members }, model.recordMembership())
    while (!model.hasMember('ana')) await new Promise(setImmediate)
    model.leaveToRosterRead({ kind: 'meta', id: 'ana', update: { seq: 1, meta: { status: 'back' } } })
    await merged
    expect(model.metaOf('ana')).toEqual({ status: 'back' })
  })
})
