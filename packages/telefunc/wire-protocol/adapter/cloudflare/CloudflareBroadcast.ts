/// <reference types="@cloudflare/workers-types" />
export { CloudflareBroadcast }

import {
  getBucketCoordinatorScale,
  getDeterministicKeyBucketIndex,
  readLocationBucket,
  type CloudflareScale,
  type LocationBucket,
} from './routing.js'
import type { CallOptions, Invoke } from './OrderedStubs.js'
import type {
  BackendReceiver,
  BroadcastDriver,
  BroadcastPayload,
  BroadcastRoute,
  DriverAttempt,
  PlaneServer,
  PublishResult,
} from '../../backend/driver.js'
import { broadcastRouteKey } from '../../backend/routeKey.js'
import { assert } from '../../../utils/assert.js'
import { hasProp } from '../../../utils/hasProp.js'
import { getOrCreate } from '../../../utils/getOrCreate.js'
import { currentBroadcastMember } from './session.js'
import {
  currentCloudflareHostKey,
  getCloudflareExtensionPlanes,
  type BroadcastDelivery,
  type CloudflareRegions,
  type TelefuncExtensionNamespace,
} from './extensions.js'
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
  BroadcastCalls,
  BroadcastNamespace,
} from './broadcastRpc.js'
import { CloudflareBroadcastMember } from './CloudflareBroadcastMember.js'
import type { CloudflareBroadcastAuthorityState } from './CloudflareBroadcastAuthorityState.js'

/** A call through `calls` to the named instance, opened in `locationHint`'s bucket. */
type NamedCall<T> = {
  calls: BroadcastCalls
  name: string
  locationHint: LocationBucket | null
  invoke: Invoke<TelefuncBroadcastStub, T> | Promise<Invoke<TelefuncBroadcastStub, T>>
  options?: CallOptions
}

/** The Telefunc Durable Object binding, as Broadcast and the extensions' planes call it. */
type CloudflareNamespace = BroadcastNamespace & TelefuncExtensionNamespace

type CloudflareBroadcastOptions = {
  baseInstanceName: string
  scale?: CloudflareScale
  locationFallback: LocationBucket
  getNamespace: () => CloudflareNamespace
}

/** The Cloudflare backend of the isolate: Broadcast's driver and the extensions' planes.
 *  It knows where each key's authority and each bucket's coordinators live, and has their
 *  RPC handlers. Each session DO subscribes through its own `CloudflareBroadcastMember`. */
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

  member(id: string, calls: BroadcastCalls): CloudflareBroadcastMember {
    return new CloudflareBroadcastMember({ broadcast: this, id, calls })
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

  /** From a session DO, through its ordered stubs; from elsewhere, as a cron trigger,
   *  through a fresh stub. Async, so the caller gets a native promise: a stub's
   *  RpcPromise is callable, which `isPromise` doesn't take for a promise. */
  async publish(route: BroadcastRoute, payload: BroadcastPayload): Promise<PublishResult> {
    const name = this.authorityName(route.key)
    const member = currentBroadcastMember()
    let owned: string | Uint8Array
    if (typeof payload === 'string') owned = payload
    else owned = new Uint8Array(payload)
    const request = { key: route.key, kind: route.kind, payload: owned }
    const send = (authority: TelefuncBroadcastStub) => authority.telefuncBroadcastPublish(request)
    let answer
    if (member === undefined) {
      answer = await send(this.stubByName(name, null))
    } else {
      answer = await this.callByName({
        calls: member.calls,
        name,
        locationHint: member.bucket,
        invoke: send,
      })
    }
    if (answer.kind === 'lost') throw lostDeliveryError(route.key, answer)
    return answer.info
  }

  /** At the key's authority: sequences the publish, reads its presence and
   *  forwards it, all in one synchronous turn, so forwards leave through this
   *  DO's ordered stubs in `seq` order. */
  async publishToSubscribers(
    authorityState: CloudflareBroadcastAuthorityState,
    calls: BroadcastCalls,
    request: BroadcastPublishRequest,
  ): Promise<PublishAnswer> {
    const { key, kind, payload } = request
    const info = { seq: authorityState.nextSequence(key), timestamp: Date.now() }
    const presence = authorityState.livePresence(broadcastRouteKey({ key, kind }), info.timestamp)
    const loss = await this.forward(
      calls,
      key,
      {
        routes: [{ key, kind }],
        payload,
        info,
      },
      presence,
    )
    if (loss === null) return { kind: 'published', info }
    return { kind: 'lost', ...loss }
  }

  /** Sends `delivery` across to each bucket once, to the coordinator `key` picks there,
   *  which hands it to the bucket's `members`; resolves, once every coordinator answered,
   *  to what the delivery lost, or null where every member DO took it. The forwards leave
   *  through `calls` before this returns, so a DO's forwards for one key reach each
   *  coordinator in the order it made them. */
  async forward(
    calls: BroadcastCalls,
    key: string,
    delivery: BroadcastDelivery,
    members: Iterable<MemberPlacement>,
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
      try {
        const loss = await this.callByName({
          calls,
          name: this.coordinatorName(key, bucket),
          locationHint: bucket,
          invoke: (coordinator) => coordinator.telefuncBroadcastForward({ ...delivery, members }),
        })
        if (loss === null) return
        lost += loss.lost
        reason ??= loss.reason
      } catch (error) {
        lost += members.length
        reason ??= carriedError(error)
      }
    }
    await Promise.all(Array.from(membersByBucket, forwardThrough))
    if (reason === undefined) return null
    return { lost, total, reason }
  }

  /** Broadcast's regions as an extension's Durable Object sends through them, from the DO
   *  owning `calls`: a forward rejects once a member DO failed to take its delivery. */
  regions(calls: BroadcastCalls): CloudflareRegions {
    return {
      forward: async (key, delivery, members) => {
        const loss = await this.forward(calls, key, delivery, members)
        if (loss !== null) throw lostDeliveryError(key, loss)
      },
    }
  }

  /** At a bucket coordinator: delivers a forwarded delivery to the named member DOs, in
   *  arrival order. Returns what they lost of it, or null where none lost any. */
  async forwardToBucket(
    calls: BroadcastCalls,
    { members, ...delivery }: BroadcastForwardRequest,
  ): Promise<ForwardLoss | null> {
    const deliveries = await Promise.allSettled(
      members.map((member) =>
        calls.call({
          target: member,
          open: () => this.stubById(member),
          invoke: (stub) => stub.telefuncBroadcastDeliver(delivery),
        }),
      ),
    )
    const keys = delivery.routes.map((route) => route.key).join("', '")
    return reportLostDeliveries(`Cloudflare Broadcast delivery of '${keys}'`, deliveries)
  }

  /** A call from the DO owning `calls`, through its stub for the named instance. */
  callByName<T>({ calls, name, locationHint, invoke, options }: NamedCall<T>): Promise<T> {
    return calls.call({
      target: name,
      open: () => this.stubByName(name, locationHint),
      invoke,
      options,
    })
  }

  authorityName(key: string): string {
    return `${this.baseInstanceName}:broadcast:authority:${key}`
  }

  private coordinatorName(key: string, locationBucket: LocationBucket): string {
    const bucketShardCount = getBucketCoordinatorScale(this.scale, locationBucket)
    const bucketShardOrdinal = getDeterministicKeyBucketIndex(key, bucketShardCount)
    return `${this.baseInstanceName}:broadcast:${locationBucket}:${bucketShardOrdinal}`
  }

  /** Hinted with `locationFallback` outside a session: Cloudflare places a
   *  DO on its first `get()`, for good. */
  private stubByName(name: string, locationHint: LocationBucket | null): TelefuncBroadcastStub {
    const namespace = this.getNamespace()
    return namespace.get(namespace.idFromName(name), { locationHint: locationHint ?? this.locationFallback })
  }

  private stubById(id: string): TelefuncBroadcastStub {
    const namespace = this.getNamespace()
    return namespace.get(namespace.idFromString(id))
  }
}

/** Logs the deliveries that failed, with the first one's reason; returns
 *  how many were lost, with the routes a member DO had no receiver for,
 *  and why, or null where none was. */
function reportLostDeliveries(delivery: string, outcomes: PromiseSettledResult<number>[]): ForwardLoss | null {
  let failed = 0
  let missing = 0
  let reason: unknown
  for (const outcome of outcomes) {
    if (outcome.status === 'fulfilled') {
      missing += outcome.value
    } else {
      if (failed === 0) reason = outcome.reason
      failed++
    }
  }
  if (failed > 0) {
    console.error(`${delivery} lost to ${failed}/${outcomes.length} Durable Objects: ${reason}`)
  }
  const lost = failed + missing
  if (lost === 0) return null
  if (failed > 0) return { lost, reason: carriedError(reason) }
  const noReceiver = new Error(`${delivery} had no receiver for ${missing} of its owed routes`)
  return { lost, reason: carriedError(noReceiver) }
}

/** The rejection of a delivery of `key` that lost `loss`, with why as its
 *  cause, as the error was caught. */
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
  if (!(error instanceof Error)) return error
  return Object.assign(error, marks)
}
