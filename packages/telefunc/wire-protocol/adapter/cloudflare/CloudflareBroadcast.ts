/// <reference types="@cloudflare/workers-types" />
export { CloudflareBroadcast, BROADCAST_LEASE_EXTENSION }

import {
  relayCount,
  getDeterministicKeyBucketIndex,
  readLocationBucket,
  type CloudflareScale,
  type LocationBucket,
} from './routing.js'
import { Links, type CallOptions, type Invoke, type LossyOutcome } from './linkQueue.js'
import { extensionStub } from './extensions.js'
import type { BroadcastPayload, BroadcastRoute, PublishResult } from '../../backend/driver.js'
import { isLossy, ownBinaryPayload } from '../../channel/broadcastPayload.js'
import { broadcastRouteKey } from '../../backend/broadcast/routeKey.js'
import { assert } from '../../../utils/assert.js'
import { hasProp } from '../../../utils/hasProp.js'
import { getOrCreate } from '../../../utils/getOrCreate.js'
import { currentCloudflareSession } from './session.js'
import type { BroadcastDelivery, CloudflareRegions, TelefuncExtensionStub } from './extensions.js'
import type {
  BroadcastPublishRequest,
  BroadcastForwardRequest,
  ForwardLoss,
  DeliveryLoss,
  PublishAnswer,
  ErrorMarks,
  CarriedError,
  MemberPlacement,
  TelefuncBroadcastStub,
  BroadcastLeaseMethods,
  BroadcastNamespace,
} from './broadcastRpc.js'
import { CloudflareBroadcastMember } from './CloudflareBroadcastMember.js'
import type { CloudflareBroadcastAuthorityState } from './CloudflareBroadcastAuthorityState.js'

const BROADCAST_LEASE_EXTENSION = 'telefunc:broadcast'
const LEASE_METHODS = [
  'telefuncBroadcastGrant',
  'telefuncBroadcastHold',
  'telefuncBroadcastRenew',
  'telefuncBroadcastRelease',
] as const satisfies readonly (keyof BroadcastLeaseMethods)[]

type CloudflareBroadcastOptions = {
  baseInstanceName: string
  scale?: CloudflareScale
  locationFallback: LocationBucket
  getNamespace: () => BroadcastNamespace
}

/** The Cloudflare Broadcast driver of the isolate: where each key's authority and each bucket's relays live, and
 *  their RPC handlers. Each session DO subscribes through its own `CloudflareBroadcastMember`. */
class CloudflareBroadcast {
  private readonly baseInstanceName: string
  private readonly scale: CloudflareScale | undefined
  private readonly locationFallback: LocationBucket
  private readonly getNamespace: () => BroadcastNamespace

  constructor({ baseInstanceName, scale, locationFallback, getNamespace }: CloudflareBroadcastOptions) {
    this.baseInstanceName = baseInstanceName
    this.scale = scale
    this.locationFallback = locationFallback
    this.getNamespace = getNamespace
  }

  member(id: string, links: Links): CloudflareBroadcastMember {
    return new CloudflareBroadcastMember({ broadcast: this, id, links })
  }

  async publish(route: BroadcastRoute, payload: BroadcastPayload): Promise<PublishResult> {
    const member = currentCloudflareSession()?.broadcast
    const links = member?.links ?? this.links()
    const request = {
      key: route.key,
      kind: route.kind,
      payload: typeof payload === 'string' ? payload : ownBinaryPayload(payload),
    }
    const authority = { name: this.authorityName(route.key), hint: member?.bucket ?? undefined }
    const frame = { kind: 'publish', request } as const
    try {
      if (isLossy(payload)) {
        const outcome = await links.send(authority, frame, { slot: broadcastRouteKey(route) })
        if (outcome.kind === 'dropped') {
          throw new Error(
            `Cloudflare Broadcast dropped a lossy publish of '${route.key}' that its Durable Object had no room to queue`,
          )
        }
        // The authority answers a lossy publish as it takes it.
        assert(outcome.answer.kind === 'published')
        return outcome.answer.info
      }
      const answer = await links.send(authority, frame, { settled: 'publish' })
      if (answer.kind === 'lost') throw lostDeliveryError(route.key, answer)
      return answer.info
    } finally {
      if (member === undefined) links.close()
    }
  }

  callAuthority<T>(
    links: Links,
    key: string,
    locationHint: LocationBucket | null,
    invoke: Invoke<BroadcastLeaseMethods, T> | Promise<Invoke<BroadcastLeaseMethods, T>>,
    options?: CallOptions,
  ): Promise<T> {
    const via = (call: Invoke<BroadcastLeaseMethods, T>) => (peer: TelefuncExtensionStub) =>
      call(extensionStub<BroadcastLeaseMethods>(peer, BROADCAST_LEASE_EXTENSION, LEASE_METHODS))
    return links.call(
      { name: this.authorityName(key), hint: locationHint ?? undefined },
      typeof invoke === 'function' ? via(invoke) : afterGrant(invoke),
      options,
    )

    async function afterGrant(deferred: Promise<Invoke<BroadcastLeaseMethods, T>>) {
      return via(await deferred)
    }
  }

  /** At the key's authority: sequences the publish, reads its presence and forwards it, all in one synchronous turn,
   *  so forwards leave through this DO's links in `seq` order. */
  async publishToSubscribers(
    authorityState: CloudflareBroadcastAuthorityState,
    links: Links,
    request: BroadcastPublishRequest,
  ): Promise<PublishAnswer> {
    const { key, kind, payload } = request
    const info = authorityState.sequences.next(key, Date.now())
    const route = { key, kind }
    const routeKey = broadcastRouteKey(route)
    const presence = authorityState.livePresence(routeKey, info.timestamp)
    const slot = isLossy(payload) ? routeKey : undefined
    const forwarding = this.forward(
      links,
      key,
      { routes: [route], payload, info, slot },
      presence,
      slot === undefined ? 'settled' : 'lossy-publish',
    )
    if (slot !== undefined) {
      links.track(reportLostPublish(key, forwarding))
      return { kind: 'published', info }
    }
    const loss = await forwarding
    return loss === null ? { kind: 'published', info } : { kind: 'lost', ...loss }
  }

  /** Copies a delivery once across each bucket, directly or through its relay. */
  private async forward(
    links: Links,
    key: string,
    delivery: BroadcastDelivery,
    members: Iterable<MemberPlacement>,
    mode: 'settled' | 'intake' | 'lossy-publish',
  ): Promise<DeliveryLoss | null> {
    const membersByBucket = new Map<string, string[]>()
    let total = 0
    for (const { member, bucket } of members) {
      getOrCreate(membersByBucket, bucket, () => []).push(member)
      total++
    }
    let lost = 0
    let reason: CarriedError | undefined
    const forwardThrough = async ([name, members]: [string, string[]]) => {
      const bucket = readLocationBucket(name)
      const count = relayCount(this.scale, bucket)
      try {
        let loss: ForwardLoss | null | undefined
        if (count === 0) {
          loss = await deliverToMembers(links, members, delivery)
          // The delivery already logged direct lossy member failures.
          if (mode === 'lossy-publish') return
        } else {
          const relay = { name: this.relayName(key, bucket, count), hint: bucket }
          const settled = mode === 'settled'
          const frame = {
            kind: 'forward',
            request: { ...delivery, members, settled: settled ? true : undefined },
          } as const
          loss =
            delivery.slot === undefined
              ? await links.send(relay, frame, { settled: settled ? 'forward' : undefined, payloadKey: delivery })
              : sentAnswer(await links.send(relay, frame, { slot: delivery.slot, payloadKey: delivery }))
        }
        if (loss == null) return
        lost += loss.lost
        reason ??= loss.reason
      } catch (error) {
        lost += members.length
        reason ??= carriedError(error)
      }
    }
    await Promise.all(Array.from(membersByBucket, forwardThrough))
    return reason === undefined ? null : { lost, total, reason }
  }

  regions(links: Links): CloudflareRegions {
    return {
      forward: async (key, delivery, members) => {
        const loss = await this.forward(links, key, delivery, members, delivery.owed === true ? 'settled' : 'intake')
        if (loss !== null) throw lostDeliveryError(key, loss)
      },
    }
  }

  /** Delivers in arrival order to the session DOs in this bucket. */
  async forwardToBucket(
    links: Links,
    { members, settled, ...delivery }: BroadcastForwardRequest,
  ): Promise<ForwardLoss | null> {
    const delivering = deliverToMembers(links, members, delivery)
    if (settled === true) return delivering
    links.track(reportUnexpectedLoss(delivering))
    return null
  }

  links(keepAlive?: (task: Promise<void>) => void): Links {
    return new Links(
      ({ name, hint, byId }) => (byId === true ? this.stubById(name) : this.stubByName(name, hint ?? null)),
      keepAlive,
    )
  }

  authorityName(key: string): string {
    return `${this.baseInstanceName}:broadcast:authority:${key}`
  }

  private relayName(key: string, locationBucket: LocationBucket, count: number): string {
    const bucketShardOrdinal = getDeterministicKeyBucketIndex(key, count)
    return `${this.baseInstanceName}:broadcast:${locationBucket}:${bucketShardOrdinal}`
  }

  /** Hinted with `locationFallback` outside a session: Cloudflare places a DO on its first `get()`, for good. */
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
  const { slot } = delivery
  const outcomes = await Promise.allSettled(
    members.map(async (name) => {
      const target = { name, byId: true } as const
      const frame = { kind: 'deliver', delivery } as const
      return slot === undefined ? links.send(target, frame) : sentAnswer(await links.send(target, frame, { slot }))
    }),
  )
  const keys = delivery.routes.map((route) => route.key).join("', '")
  return reportLostDeliveries(`Cloudflare Broadcast delivery of '${keys}'`, outcomes)
}

/** What a lossy frame answered when it went itself: a newer frame that replaced it answers for both. */
function sentAnswer<T>(outcome: LossyOutcome<T>): T | null {
  return outcome.kind === 'sent' ? outcome.answer : null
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

/** Logs the deliveries that failed, with the first one's reason; returns how many were lost, with the routes a member
 *  DO had no receiver for, and why, or null where none was. */
function reportLostDeliveries(delivery: string, outcomes: PromiseSettledResult<number | null>[]): ForwardLoss | null {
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
  if (failed > 0) console.error(`${delivery} lost to ${failed}/${outcomes.length} Durable Objects: ${reason}`)
  const lost = failed + missing
  if (lost === 0) return null
  return {
    lost,
    reason: carriedError(
      failed > 0 ? reason : new Error(`${delivery} had no receiver for ${missing} of its owed routes`),
    ),
  }
}

/** The rejection of a delivery of `key` that lost `loss`, with why as its cause, as the error was caught. */
function lostDeliveryError(key: string, { lost, total, reason }: DeliveryLoss): Error {
  return new Error(`Cloudflare Broadcast delivery of '${key}' lost to ${lost}/${total} Durable Objects`, {
    cause: restoredError(reason),
  })
}

function carriedError(error: unknown): CarriedError {
  const marks: ErrorMarks = {}
  if (typeof error === 'object' && error !== null) {
    if (hasProp(error, 'remote', 'boolean')) marks.remote = error.remote
    if (hasProp(error, 'retryable', 'boolean')) marks.retryable = error.retryable
    if (hasProp(error, 'overloaded', 'boolean')) marks.overloaded = error.overloaded
    if (hasProp(error, 'durableObjectId', 'string')) {
      marks.durableObjectId = error.durableObjectId
    }
  }
  return { error, marks }
}

/** The error `carried` holds, with the marks a return across Workers RPC took off it put back. */
function restoredError({ error, marks }: CarriedError): unknown {
  return error instanceof Error ? Object.assign(error, marks) : error
}
