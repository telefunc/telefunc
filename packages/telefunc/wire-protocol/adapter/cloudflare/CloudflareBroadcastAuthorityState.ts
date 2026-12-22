/// <reference types="@cloudflare/workers-types" />
export { CloudflareBroadcastAuthorityState }

import type { DurableStorage } from './sqlStorage.js'
import { SequenceBlocks } from './SequenceBlocks.js'
import { broadcastRouteKey } from '../../backend/routeKey.js'
import type { BroadcastRoute } from '../../backend/driver.js'
import type { OrderingInfo } from '../../backend/driverOrdering.js'
import { leaseRegistered, Leases, type LeaseRegistered, type LeaseRemoved, type LeaseRenewed } from './leases.js'
import type {
  MemberPlacement,
  BroadcastLeaseRequest,
  BroadcastHoldRequest,
  BroadcastReleaseRequest,
} from './broadcastRpc.js'

/** The Broadcast state of a key authority DO, in its SQLite storage: each key's `seq` and
 *  each route's member presence. The tables are created on first use, so a DO in another
 *  role never has them. */
class CloudflareBroadcastAuthorityState {
  private readonly storage: DurableStorage
  private readonly leases: Leases<MemberPlacement>
  private readonly sequences: SequenceBlocks
  /** The alarm this run of the object set, null for none; undefined until it first sets
   *  or clears it. */
  private alarmAt: number | null | undefined = undefined

  constructor(state: { storage: DurableStorage }) {
    this.storage = state.storage
    this.sequences = new SequenceBlocks(this.storage.sql)
    this.leases = new Leases(this.storage.sql)
  }

  /** A grant for a member DO's writes of presence here; a member DO that holds
   *  no presence lapses with its grant. */
  async grant(member: string): Promise<number> {
    return this.scheduledTransaction(() => this.leases.grant(member, Date.now()))
  }

  /** The RPC reply waits for the write. A hold that came before is answered as it was. */
  async hold({ key, kind, member, lease, bucket, order }: BroadcastHoldRequest): Promise<LeaseRegistered> {
    const scope = broadcastRouteKey({ key, kind })
    const leased = { scope, holder: member, lease, bucket }
    const register = () => this.leases.register({ lease: leased, order, now: Date.now() })
    return leaseRegistered(await this.scheduledTransaction(register))
  }

  renew({ key, kind, member, lease }: BroadcastLeaseRequest): LeaseRenewed {
    const scope = broadcastRouteKey({ key, kind })
    return this.leases.renew({ lease: { scope, holder: member, lease }, now: Date.now() })
  }

  async release({ key, kind, member, lease, order }: BroadcastReleaseRequest): Promise<LeaseRemoved> {
    const scope = broadcastRouteKey({ key, kind })
    const held = { scope, holder: member, lease }
    const remove = () => this.leases.remove({ lease: held, order, now: Date.now() })
    return this.scheduledTransaction(remove)
  }

  /** Reclaims expired holders and reschedules for the next deadline. */
  async alarm(): Promise<void> {
    this.alarmAt = null
    await this.scheduledTransaction(() => this.leases.sweep(Date.now()))
  }

  /** The next `seq` of a publish of `route`'s key, and the route's live presence then. */
  sequencedPresence(route: BroadcastRoute, now: number): { info: OrderingInfo; presence: MemberPlacement[] } {
    const info = this.sequences.next(route.key, now)
    return { info, presence: this.livePresence(broadcastRouteKey(route), info.timestamp) }
  }

  /** The route's member DOs whose presence is unexpired, each with its bucket. */
  livePresence(routeKey: string, now: number): MemberPlacement[] {
    return this.leases.live([routeKey], now, (member, bucket) => ({ member, bucket }))
  }

  /** Runs `fn` in a transaction, then sets the alarm to what it stored. */
  private async scheduledTransaction<T>(fn: () => T): Promise<T> {
    const result = this.storage.transactionSync(fn)
    await this.scheduleSweep()
    return result
  }

  /** Sets the alarm to when a holder may next go idle in the turn of the write that
   *  changed it, with no `await` between them, so both are stored or neither. An earlier
   *  alarm sets the next one when it fires. */
  private scheduleSweep(): Promise<void> {
    const next = this.leases.nextSweep(Date.now())
    const current = this.alarmAt
    if (next === null) {
      if (current === null) return Promise.resolve()
      this.alarmAt = null
      return this.storage.deleteAlarm()
    }
    if (current !== undefined && current !== null && current <= next) return Promise.resolve()
    this.alarmAt = next
    return this.storage.setAlarm(next)
  }
}
