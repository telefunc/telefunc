/// <reference types="@cloudflare/workers-types" />
export { CloudflareBroadcast, SERVER_HELLO_HEADER, OPENED_HEADER, SCOPE_REFUSED_STATUS }
export type { AnsweredSocket, CloudflareNamespace }

import {
  relayCount,
  getDeterministicKeyBucketIndex,
  readLocationBucket,
  type CloudflareScale,
  type LocationBucket,
} from './routing.js'
import { Links, type LinkTarget } from './Links.js'
import type { MessageId } from '../../backend/HeardSenders.js'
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
import type { ConnectedServers, ServerHello } from './ConnectedServers.js'
import type { KeptMessages, Place } from './KeptMessages.js'
import { ScopeRefused, serverMethodsOf, type OpenedSocket, type WebSocketEnd } from './ServerConnection.js'
import { sessionOf } from './serverNames.js'
import type { SequenceBlocks } from './SequenceBlocks.js'
import { TransientRetry, carriedError, restoredError, type CarriedError } from './transientRetry.js'
import {
  currentCloudflareHostKey,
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
  TelefuncBroadcastStub,
} from './linkProtocol.js'
import { CloudflareBroadcastMember } from './CloudflareBroadcastMember.js'

/** Holds the `ServerHello` of a request that opens a server's connection. A page's request
 *  never carries it: `serve()` takes it off. */
const SERVER_HELLO_HEADER = 'x-telefunc-server-hello'
/** Holds when the connection opened, and the `Place` of the object's last message then. */
const OPENED_HEADER = 'x-telefunc-opened'
/** The answer to a connection whose first scope the object refuses. */
const SCOPE_REFUSED_STATUS = 409

/** How long a server that answers no delivery holds up the answer to a publish: then its connection is given up,
 *  and it gets what it missed as it connects again. */
const SERVER_ANSWERS_MS = 2_000

/** A stub of the Telefunc Durable Object, which servers also open their connections through. */
type CloudflareStub = TelefuncBroadcastStub & {
  fetch(
    url: string,
    init: { headers: Record<string, string> },
  ): Promise<{
    status: number
    headers: { get(name: string): string | null }
    webSocket: AnsweredSocket | null
  }>
}

type AnsweredSocket = WebSocketEnd & {
  accept(): void
  addEventListener(type: 'close' | 'error', listener: () => void): void
}

type ServerOpening = {
  /** Where the server's pages reach Telefunc. */
  url: string
  hello: ServerHello
  onEnd: () => void
}

type BroadcastNamespace = {
  idFromName(name: string): unknown
  idFromString(id: string): unknown
  get(id: unknown, options?: { locationHint: LocationBucket }): CloudflareStub
}

/** The Telefunc Durable Object's namespace, as Broadcast and the extensions' planes call it. */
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

/** Gives up the connections of `members`, which didn't take a delivery, kept at `place` if it is. */
type GiveUp = (members: string[], place: Place | undefined) => void

/** A key's authority: its `seq`, the servers connected to it and the messages it keeps. */
type BroadcastAuthority = {
  sequences: SequenceBlocks
  servers: ConnectedServers
  kept: KeptMessages
  giveUp: GiveUp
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
    const { getNamespace, locationFallback } = this
    return getCloudflareExtensionPlanes({ getNamespace, locationFallback, openLinks: () => this.links() })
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
    const lossy = isLossy(payload)
    let id: MessageId | undefined
    if (!lossy) id = links.nextMessageId()
    const request = { key: route.key, kind: route.kind, payload: owned, id }
    const authority = { name: this.authorityName(route.key), hint: member?.bucket ?? undefined }
    const frame = { kind: 'publish', request } as const
    const barrier = route.key
    try {
      if (lossy) {
        const slot = broadcastRouteKey(route)
        const outcome = await links.send(authority, frame, { slot, barrier })
        if (outcome.kind === 'dropped') {
          throw new Error(`Cloudflare dropped a queued lossy publish for '${route.key}'.`)
        }
        return outcome.answer
      }
      return await links.send(authority, frame, { barrier, outlastsOutage: true })
    } finally {
      if (member === undefined) links.close()
    }
  }

  /** Opens a server's connection to `target`, by a request to where its pages reach
   *  Telefunc: a class with a `fetch()` of its own hands such a request to Telefunc's. */
  async connect({ name, hint }: LinkTarget, { url, hello, onEnd }: ServerOpening): Promise<OpenedSocket> {
    const headers = { Upgrade: 'websocket', [SERVER_HELLO_HEADER]: encodeURIComponent(JSON.stringify(hello)) }
    const response = await this.stubByName(name, hint ?? null).fetch(url, { headers })
    const socket = response.webSocket
    if (response.status === SCOPE_REFUSED_STATUS) throw new ScopeRefused()
    const opened = response.headers.get(OPENED_HEADER)
    if (!socket || opened === null) {
      throw new Error(`The Durable Object '${name}' refused a connection with status ${response.status}`)
    }
    socket.addEventListener('close', onEnd)
    socket.addEventListener('error', onEnd)
    socket.accept()
    return { socket, ...JSON.parse(opened) }
  }

  /** Whether `server`'s session DO still is that run. */
  async isHere(links: Links, server: string): Promise<boolean> {
    const target = { name: sessionOf(server), byId: true } as const
    const retry = new TransientRetry()
    for (;;) {
      try {
        const options = { deadline: retry.deadline }
        return await links.call(target, (peer) => serverMethodsOf(peer).isHere(server), options)
      } catch (error) {
        const delay = retry.delayAfter(error)
        if (delay === null) throw error
        await new Promise((resolve) => setTimeout(resolve, delay))
      }
    }
  }

  /** At the key's authority: sequences the publish, keeps it and forwards it to the servers
   *  that take its kind, all in one synchronous turn, so forwards leave through this DO's
   *  links in `seq` order. `giveUp` gets the member DOs that didn't take it: each connects
   *  again and gets it then, so it isn't lost. */
  async publishToSubscribers(
    { sequences, servers, kept, giveUp }: BroadcastAuthority,
    links: Links,
    request: BroadcastPublishRequest,
  ): Promise<PublishResult> {
    const { key, kind, payload, id } = request
    const route = { key, kind }
    const info = sequences.next(key, Date.now(), { lastAwake: servers.last })
    servers.remember(info)
    const lossy = isLossy(payload)
    const delivery: BroadcastDelivery = { routes: [route], payload, info, id }
    let mode: Forwarding['mode'] = 'settled'
    if (lossy) {
      delivery.lossy = true
      mode = 'lossy-publish'
    } else {
      const scopes = [kind]
      delivery.place = kept.keep(kind, { scopes, payload, info, id })
      delivery.before = servers.follow(scopes, delivery.place.at)
    }
    const forwarding = this.forward(links, { key, delivery, members: servers.takersOf([kind]), mode })
    if (lossy) {
      links.track(reportLostPublish(key, forwarding))
      return info
    }
    const loss = await forwarding
    if (loss !== null) giveUp(loss.failed, delivery.place)
    return info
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
    const failed: string[] = []
    let reason: CarriedError | undefined
    // Counted as each bucket answers, so `reason` is the first loss heard of.
    const count = async ([name, members]: [string, string[]]) => {
      const loss = await this.forwardInBucket(links, { forwarding, name, members })
      if (loss === null) return
      lost += loss.lost
      failed.push(...loss.failed)
      reason ??= loss.reason
    }
    await Promise.all(Array.from(membersByBucket, count))
    if (reason === undefined) return null
    return { lost, total, reason, failed }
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
      const relay = { name: this.relayName(key, bucket, count), hint: bucket, answersWithin: 2 * SERVER_ANSWERS_MS }
      let settled: true | undefined
      if (mode === 'settled') settled = true
      const frame = { kind: 'forward', delivery, members, settled } as const
      return await sendDelivery(links, { target: relay, frame, order: deliveryOrder(delivery) })
    } catch (error) {
      return { lost: members.length, reason: carriedError(error), failed: members }
    }
  }

  /** `giveUp` gets the member DOs that didn't take an owed delivery, or a kept one, which
   *  isn't lost: each connects again and gets it then. */
  regions(links: Links, giveUp: GiveUp): CloudflareRegions {
    return {
      forward: async (key, delivery, members) => {
        const kept = delivery.place !== undefined
        let mode: Forwarding['mode'] = 'intake'
        if (delivery.owed === true || kept) mode = 'settled'
        const loss = await this.forward(links, { key, delivery, members, mode })
        if (loss === null) return
        if (delivery.owed === true || kept) giveUp(loss.failed, delivery.place)
        if (delivery.owed === true || !kept) throw lostDeliveryError(key, loss)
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
  private stubByName(name: string, locationHint: string | null): CloudflareStub {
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
    members.map((name) => {
      const target = { name, byId: true, answersWithin: SERVER_ANSWERS_MS } as const
      return sendDelivery(links, { target, frame, order })
    }),
  )
  return reportLostDeliveries(delivery.routes, members, outcomes)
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

/** Prefer the first failed call's cause over the count of missing receivers. */
function reportLostDeliveries(
  routes: BroadcastRoute[],
  members: string[],
  outcomes: PromiseSettledResult<number | null>[],
): ForwardLoss | null {
  const failed = members.filter((_, i) => outcomes[i]?.status === 'rejected')
  let missing = 0
  let reason: unknown
  for (const outcome of outcomes) {
    if (outcome.status === 'fulfilled') missing += outcome.value ?? 0
    else reason ??= outcome.reason
  }
  const lost = failed.length + missing
  if (lost === 0) return null
  const keys = routes.map((route) => route.key).join("', '")
  const delivery = `Cloudflare Broadcast delivery of '${keys}'`
  if (failed.length > 0) {
    console.error(`${delivery} lost to ${failed.length}/${outcomes.length} Durable Objects: ${reason}`)
    return { lost, reason: carriedError(reason), failed }
  }
  const noReceiver = new Error(`${delivery} had no receiver for ${missing} of its owed routes`)
  return { lost, reason: carriedError(noReceiver), failed }
}

/** The rejection of a delivery of `key` that lost `loss`, with why as its cause: the error as
 *  it was caught. */
function lostDeliveryError(key: string, { lost, total, reason }: DeliveryLoss): Error {
  const message = `Cloudflare Broadcast delivery of '${key}' lost to ${lost}/${total} Durable Objects`
  return new Error(message, { cause: restoredError(reason) })
}
