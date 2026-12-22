/// <reference types="@cloudflare/workers-types" />
export type {
  BroadcastHoldRequest,
  BroadcastLeaseRequest,
  BroadcastNamespace,
  BroadcastReleaseRequest,
  MemberPlacement,
  BroadcastLeaseMethods,
}

import type { LocationBucket } from './routing.js'
import type { BroadcastRoute } from '../../backend/driver.js'
import type { TelefuncBroadcastStub } from './linkProtocol.js'
import type { LeaseOrder, LeaseRegistered, LeaseRemoved, LeaseRenewed } from './leases.js'

/** A member DO, by id, and the bucket its session was placed in, as it was stored or
 *  sent: `forward()` checks each bucket once. */
type MemberPlacement = { member: string; bucket: string }

/** A member DO's presence on a route, at the key's authority, by DO id and
 *  the lease of its subscription there. */
type BroadcastLeaseRequest = {
  key: string
  kind: BroadcastRoute['kind']
  member: string
  lease: string
}
/** Records the presence, in the bucket its member DO was placed in. */
type BroadcastHoldRequest = BroadcastLeaseRequest & { bucket: LocationBucket; order: LeaseOrder }
type BroadcastReleaseRequest = BroadcastLeaseRequest & { order: LeaseOrder }

type BroadcastLeaseMethods = {
  /** A new grant for the member DO, for its writes of presence at this key's authority
   *  (`leases.ts`). */
  telefuncBroadcastGrant(member: string): Promise<number>
  telefuncBroadcastHold(request: BroadcastHoldRequest): Promise<LeaseRegistered>
  telefuncBroadcastRenew(request: BroadcastLeaseRequest): Promise<LeaseRenewed>
  telefuncBroadcastRelease(request: BroadcastReleaseRequest): Promise<LeaseRemoved>
}

type BroadcastNamespace = {
  idFromName(name: string): unknown
  idFromString(id: string): unknown
  get(id: unknown, options?: { locationHint: LocationBucket }): TelefuncBroadcastStub
}
