/// <reference types="@cloudflare/workers-types" />
export { CloudflareBroadcast, BROADCAST_LEASE_EXTENSION }

import {
  relayCount,
  getDeterministicKeyBucketIndex,
  readLocationBucket,
  type CloudflareScale,
  type LocationBucket,
} from './routing.js'
import { Links, viewedInvoke, type CallOptions, type Invoke, type LinkTarget } from './Links.js'
import {
  broadcastRouteKey,
  type BackendReceiver,
  type BroadcastDriver,
  type BroadcastPayload,
  type BroadcastRoute,
  type DriverAttempt,
  type PlaneServer,
  type PublishResult,
} from '../../backend/driver.js'
import { isLossy, ownBinaryPayload } from '../../channel/broadcastPayload.js'
import { assert } from '../../../utils/assert.js'
import { getOrCreate } from '../../../utils/getOrCreate.js'
import { currentBroadcastMember } from './session.js'
import { carriedError, restoredError, type CarriedError } from './transientRetry.js'
import {
  currentCloudflareHostKey,
  extensionStub,
  getCloudflareExtensionPlanes,
  type CloudflareRegions,
  type MemberPlacement,
  type TelefuncExtensionNamespace,
} from './extensions.js'
import type {
  Answers,
  BroadcastDelivery,
  BroadcastPublishRequest,
  BroadcastForwardRequest,
  ForwardLoss,
  DeliveryLoss,
  Frame,
  PublishAnswer,
  TelefuncBroadcastStub,
  TelefuncExtensionStub,
} from './linkProtocol.js'
import type { BroadcastLeaseMethods, BroadcastNamespace } from './broadcastRpc.js'
import { CloudflareBroadcastMember } from './CloudflareBroadcastMember.js'
import type { CloudflareBroadcastAuthorityState } from './CloudflareBroadcastAuthorityState.js'

const BROADCAST_LEASE_EXTENSION = 'telefunc:broadcast'
const LEASE_METHODS = [
  'telefuncBroadcastGrant',
  'telefuncBroadcastHold',
  'telefuncBroadcastRenew',
  'telefuncBroadcastRelease',
] as const satisfies readonly (keyof BroadcastLeaseMethods)[]

/** A call through `links` to the key's authority `name`, opened in `locationHint`'s bucket. */
type AuthorityCall<T> = {
  links: Links
  name: string
  locationHint: LocationBucket | null
  invoke: Invoke<BroadcastLeaseMethods, T> | Promise<Invoke<BroadcastLeaseMethods, T>>
  options?: CallOptions
}

/** The Telefunc Durable Object binding, as Broadcast and the extensions' planes call it. */
type CloudflareNamespace = BroadcastNamespace & TelefuncExtensionNamespace

/** A delivery to copy to `members`. With `settled`, a relay answers once its members took
 *  it, with `intake` once it took it itself; `lossy-publish` is `intake`, and a direct
 *  delivery's loss isn't reported, as it logged that itself. */
type Forwarding = {
  key: string
  delivery: BroadcastDelivery
  members: Iterable<MemberPlacement>
  mode: 'settled' | 'intake' | 'lossy-publish'
}

type CloudflareBroadcastOptions = {
  baseInstanceName: string
  scale?: CloudflareScale
  locationFallback: LocationBucket
  getNamespace: () => CloudflareNamespace
}

/** The Cloudflare backend of the isolate: Broadcast's driver and the extensions' planes.
 *  It knows where each key's authority and each bucket's relays live, and has their RPC
 *  handlers. Each session DO subscribes through its own `CloudflareBroadcastMember`. */
class CloudflareBroadcast implements BroadcastDriver {
  private readonly baseInstanceName: string
  private readonly scale: CloudflareScale | undefined
  private readonly locationFallback: LocationBucket
  private readonly getNamespace: () => CloudflareNamespace

  constructor({ baseInstanceName, scale, locationFallback, getNamespace }: CloudflareBroadcastOptions) {
    this.baseInstanceName = baseInstanceName
    this.scale = scale
    this.locationFallback = locationFallback
    this.getNamespace = getNamespace
  }

  member(id: string, links: Links): CloudflareBroadcastMember {
    return new CloudflareBroadcastMember({ broadcast: this, id, links })
  }

  /** The planes of the Cloudflare extensions registered so far. */
  get planes(): PlaneServer[] {
    return getCloudflareExtensionPlanes({ getNamespace: this.getNamespace, locationFallback: this.locationFallback })
  }

  hostKey(): string {
    return currentCloudflareHostKey()
  }

  /** From a session DO, to its own member. */
  subscribe(route: BroadcastRoute, receiver: BackendReceiver): DriverAttempt {
    const member = currentBroadcastMember()
    assert(member !== undefined) // `hostKey()` refused a subscribe outside a session
    return member.openSubscription(route, receiver)
  }

  async publish(route: BroadcastRoute, payload: BroadcastPayload): Promise<PublishResult> {
    const member = currentBroadcastMember()
    const links = member?.links ?? this.links()
    let owned: BroadcastPayload = payload
    if (typeof payload !== 'string') owned = ownBinaryPayload(payload)
    const request = { key: route.key, kind: route.kind, payload: owned }
    const authority = { name: this.authorityName(route.key), hint: member?.bucket ?? undefined }
    const frame = { kind: 'publish', request } as const
    const barrier = route.key
    try {
      if (isLossy(payload)) {
        const slot = broadcastRouteKey(route)
        const outcome = await links.send(authority, frame, { slot, barrier })
        if (outcome.kind === 'dropped') {
          throw new Error(`Cloudflare dropped a queued lossy publish for '${route.key}'.`)
        }
        // The authority answers a lossy publish as it takes it.
        assert(outcome.answer.kind === 'published')
        return outcome.answer.info
      }
      const answer = await links.send(authority, frame, { barrier })
      if (answer.kind === 'lost') throw lostDeliveryError(route.key, answer)
      return answer.info
    } finally {
      if (member === undefined) links.close()
    }
  }

  callAuthority<T>({ links, name, locationHint, invoke, options }: AuthorityCall<T>): Promise<T> {
    const view = (peer: TelefuncExtensionStub) =>
      extensionStub<BroadcastLeaseMethods>(peer, BROADCAST_LEASE_EXTENSION, LEASE_METHODS)
    const target = { name, hint: locationHint ?? undefined }
    return links.call(target, viewedInvoke(view, invoke), options)
  }

  /** At the key's authority: sequences the publish, reads its presence and forwards it,
   *  all in one synchronous turn, so forwards leave through this DO's links in `seq`
   *  order. */
  async publishToSubscribers(
    authorityState: CloudflareBroadcastAuthorityState,
    links: Links,
    request: BroadcastPublishRequest,
  ): Promise<PublishAnswer> {
    const { key, kind, payload } = request
    const route = { key, kind }
    const { info, presence } = authorityState.sequencedPresence(route, Date.now())
    const lossy = isLossy(payload)
    const delivery: BroadcastDelivery = { routes: [route], payload, info }
    let mode: Forwarding['mode'] = 'settled'
    if (lossy) {
      delivery.lossy = true
      mode = 'lossy-publish'
    }
    const forwarding = this.forward(links, { key, delivery, members: presence, mode })
    if (lossy) {
      links.track(reportLostPublish(key, forwarding))
      return { kind: 'published', info }
    }
    const loss = await forwarding
    if (loss === null) return { kind: 'published', info }
    return { kind: 'lost', ...loss }
  }

  /** Copies a delivery once across each bucket, directly or through its relay. */
  private async forward(links: Links, forwarding: Forwarding): Promise<DeliveryLoss | null> {
    const membersByBucket = new Map<string, string[]>()
    let total = 0
    for (const { member, bucket } of forwarding.members) {
      getOrCreate(membersByBucket, bucket, () => []).push(member)
      total++
    }
    let lost = 0
    let reason: CarriedError | undefined
    // Counted as each bucket answers, so `reason` is the first loss heard of.
    const count = async ([name, members]: [string, string[]]) => {
      const loss = await this.forwardInBucket(links, { forwarding, name, members })
      if (loss === null) return
      lost += loss.lost
      reason ??= loss.reason
    }
    await Promise.all(Array.from(membersByBucket, count))
    if (reason === undefined) return null
    return { lost, total, reason }
  }

  /** Copies a delivery to `members`, of the bucket `name`, directly or through its relay:
   *  what of it they lost. */
  private async forwardInBucket(
    links: Links,
    { forwarding, name, members }: { forwarding: Forwarding; name: string; members: string[] },
  ): Promise<ForwardLoss | null> {
    const { key, delivery, mode } = forwarding
    const bucket = readLocationBucket(name)
    const count = relayCount(this.scale, bucket)
    try {
      if (count === 0) {
        const loss = await deliverToMembers(links, members, delivery)
        if (mode === 'lossy-publish') return null
        return loss
      }
      const relay = { name: this.relayName(key, bucket, count), hint: bucket }
      let settled: true | undefined
      if (mode === 'settled') settled = true
      const frame = { kind: 'forward', delivery, members, settled } as const
      return await sendDelivery(links, { target: relay, frame, order: deliveryOrder(delivery) })
    } catch (error) {
      return { lost: members.length, reason: carriedError(error) }
    }
  }

  regions(links: Links): CloudflareRegions {
    return {
      forward: async (key, delivery, members) => {
        let mode: Forwarding['mode'] = 'intake'
        if (delivery.owed === true) mode = 'settled'
        const loss = await this.forward(links, { key, delivery, members, mode })
        if (loss !== null) throw lostDeliveryError(key, loss)
      },
    }
  }

  /** Delivers in arrival order to the session DOs in this bucket. */
  async forwardToBucket(
    links: Links,
    { delivery, members, settled }: BroadcastForwardRequest,
  ): Promise<ForwardLoss | null> {
    const delivering = deliverToMembers(links, members, delivery)
    if (settled === true) return delivering
    links.track(reportUnexpectedLoss(delivering))
    return null
  }

  links(keepAlive?: (task: Promise<void>) => void): Links {
    return new Links({
      peer: ({ name, hint, byId }) => {
        if (byId === true) return this.stubById(name)
        return this.stubByName(name, hint ?? null)
      },
      keepAlive,
    })
  }

  authorityName(key: string): string {
    return `${this.baseInstanceName}:broadcast:authority:${key}`
  }

  private relayName(key: string, locationBucket: LocationBucket, count: number): string {
    const bucketShardOrdinal = getDeterministicKeyBucketIndex(key, count)
    return `${this.baseInstanceName}:broadcast:${locationBucket}:${bucketShardOrdinal}`
  }

  /** Hinted with `locationFallback` outside a session: Cloudflare places a DO on its
   *  first `get()`, for good. */
  private stubByName(name: string, locationHint: string | null): TelefuncBroadcastStub {
    const namespace = this.getNamespace()
    return namespace.get(namespace.idFromName(name), {
      locationHint: readLocationBucket(locationHint ?? this.locationFallback),
    })
  }

  private stubById(id: string): TelefuncBroadcastStub {
    const namespace = this.getNamespace()
    return namespace.get(namespace.idFromString(id))
  }
}

async function deliverToMembers(
  links: Links,
  members: string[],
  delivery: BroadcastDelivery,
): Promise<ForwardLoss | null> {
  const order = deliveryOrder(delivery)
  const frame = { kind: 'deliver', delivery } as const
  const outcomes = await Promise.allSettled(
    members.map((name) => sendDelivery(links, { target: { name, byId: true }, frame, order })),
  )
  return reportLostDeliveries(delivery.routes, outcomes)
}

/** A delivery's order on the links, by its first route: a lossy one replaces an older one
 *  of its route, and every one keeps the order of its key, or lane, across both kinds. */
type DeliveryOrder = { slot: string; barrier: string }

function deliveryOrder({ routes }: BroadcastDelivery): DeliveryOrder {
  const route = routes[0]
  assert(route !== undefined)
  return { slot: broadcastRouteKey(route), barrier: route.key }
}

type DeliveryFrame = Extract<Frame, { delivery: BroadcastDelivery }>
type DeliverySend<F extends DeliveryFrame> = { target: LinkTarget; frame: F; order: DeliveryOrder }

/** What `target` answers the delivery; null for a lossy one that didn't go itself, as the
 *  newer frame that replaced it answers for both. */
async function sendDelivery<F extends DeliveryFrame>(
  links: Links,
  { target, frame, order }: DeliverySend<F>,
): Promise<Answers[F['kind']] | null> {
  const { slot, barrier } = order
  if (frame.delivery.lossy !== true) return links.send(target, frame, { barrier })
  const outcome = await links.send(target, frame, { slot, barrier })
  if (outcome.kind === 'sent') return outcome.answer
  return null
}

async function reportUnexpectedLoss(delivering: Promise<ForwardLoss | null>): Promise<void> {
  try {
    await delivering
  } catch (error) {
    console.error(error)
  }
}

async function reportLostPublish(key: string, forwarding: Promise<DeliveryLoss | null>): Promise<void> {
  try {
    const loss = await forwarding
    if (loss !== null) console.error(lostDeliveryError(key, loss))
  } catch (error) {
    console.error(error)
  }
}

/** Logs the deliveries that failed, with the first one's reason; returns how many were
 *  lost, with the routes a member DO had no receiver for, and why, or null where none
 *  was. */
function reportLostDeliveries(
  routes: BroadcastRoute[],
  outcomes: PromiseSettledResult<number | null>[],
): ForwardLoss | null {
  let failed = 0
  let missing = 0
  let reason: unknown
  for (const outcome of outcomes) {
    if (outcome.status === 'fulfilled') {
      missing += outcome.value ?? 0
    } else {
      if (failed === 0) reason = outcome.reason
      failed++
    }
  }
  const lost = failed + missing
  if (lost === 0) return null
  const keys = routes.map((route) => route.key).join("', '")
  const delivery = `Cloudflare Broadcast delivery of '${keys}'`
  if (failed > 0) {
    console.error(`${delivery} lost to ${failed}/${outcomes.length} Durable Objects: ${reason}`)
    return { lost, reason: carriedError(reason) }
  }
  const noReceiver = new Error(`${delivery} had no receiver for ${missing} of its owed routes`)
  return { lost, reason: carriedError(noReceiver) }
}

/** The rejection of a delivery of `key` that lost `loss`, with why as its cause: the error as
 *  it was caught. */
function lostDeliveryError(key: string, { lost, total, reason }: DeliveryLoss): Error {
  const message = `Cloudflare Broadcast delivery of '${key}' lost to ${lost}/${total} Durable Objects`
  return new Error(message, { cause: restoredError(reason) })
}
