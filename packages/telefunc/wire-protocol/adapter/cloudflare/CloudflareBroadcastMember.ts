export { CloudflareBroadcastMember }

import type { LocationBucket } from './routing.js'
import type { Links, LinkTarget } from './Links.js'
import { ServerConnection, type ScopeReceiver } from './ServerConnection.js'
import { assert } from '../../../utils/assert.js'
import { getOrCreate } from '../../../utils/getOrCreate.js'
import {
  broadcastRouteKey,
  type BackendReceiver,
  type BroadcastRoute,
  type DriverAttempt,
} from '../../backend/driver.js'
import { reportBroadcastDeliveryLost } from '../../backend/reportBroadcastDeliveryLost.js'
import type { BroadcastDelivery } from './linkProtocol.js'
import type { CloudflareBroadcast } from './CloudflareBroadcast.js'

/** How long a route that was released accounts for what was sent to it before. */
const RETIRED_ROUTE_MS = 90_000

const DELIVERY_GAP =
  'The server may have been disconnected for longer than `config.broadcast.reconnectTimeout`, ' +
  'the messages may have exceeded `maxKeyMemory`, `maxMemory` or `config.channel.maxChannelMemory`, ' +
  "or the key's Durable Object may have restarted."

type CloudflareBroadcastMemberOptions = { broadcast: CloudflareBroadcast; id: string; links: Links }

/** A session DO as a server that takes messages: its connection to each object that sends
 *  it some, a key's authority or an extension's, and the deliveries to its subscriptions.
 *  It is addressed by the DO's id and sends through the DO's own links. */
class CloudflareBroadcastMember {
  readonly links: Links
  private readonly broadcast: CloudflareBroadcast
  readonly id: string
  /** The bucket the session was placed in, from the request that reached it. */
  bucket: LocationBucket | null = null
  /** Where that request was sent, without its query. */
  url: string | null = null
  /** This run of the DO (`serverNames.ts`): what an evicted one held is never shared with the next. */
  readonly hostKey: string
  /** By the name of the object each is to. */
  private readonly connections = new Map<string, ServerConnection>()
  private connectionCount = 0
  /** The receivers, by route key. */
  private readonly receivers = new Map<
    string,
    { receiver: ScopeReceiver; until?: never } | { until: number; receiver?: never }
  >()
  private nextRetirementExpiry = Infinity

  constructor({ broadcast, id, links }: CloudflareBroadcastMemberOptions) {
    this.broadcast = broadcast
    this.id = id
    this.links = links
    this.hostKey = `${id}.${crypto.randomUUID()}`
  }

  openSubscription(route: BroadcastRoute, receiver: BackendReceiver): DriverAttempt {
    const { key, kind } = route
    const target = { name: this.broadcast.authorityName(key), hint: this.bucket ?? undefined }
    // The object is the key's, so what it sends differs by its kind alone.
    return this.connectionTo(target, null).subscribe({
      scope: kind,
      route,
      receiver,
      onGap: () => reportBroadcastDeliveryLost(key, DELIVERY_GAP),
    })
  }

  connectionTo(target: LinkTarget, extension: string | null): ServerConnection {
    const { bucket, url } = this
    assert(bucket && url, 'A session that takes messages knows the request that reached it')
    return getOrCreate(
      this.connections,
      target.name,
      () =>
        new ServerConnection({
          links: this.links,
          target,
          extension,
          newName: () => `${this.hostKey}.${++this.connectionCount}`,
          connect: (hello, onEnd) => this.broadcast.connect(target, { url, hello: { ...hello, bucket }, onEnd }),
          receive: (route, receiver) => this.receive(route, receiver),
          onClosed: () => this.connections.delete(target.name),
        }),
    )
  }

  /** Passes `route`'s deliveries to `receiver` until the function it returns is called. */
  private receive(route: BroadcastRoute, receiver: ScopeReceiver): () => void {
    this.sweepRetiredRoutes()
    const routeKey = broadcastRouteKey(route)
    const registration = { receiver }
    this.receivers.set(routeKey, registration)
    return () => {
      if (this.receivers.get(routeKey) !== registration) return
      const until = Date.now() + RETIRED_ROUTE_MS
      this.receivers.set(routeKey, { until })
      this.nextRetirementExpiry = Math.min(this.nextRetirementExpiry, until)
    }
  }

  private sweepRetiredRoutes(): void {
    const now = Date.now()
    if (now < this.nextRetirementExpiry) return
    this.nextRetirementExpiry = Infinity
    for (const [key, { until }] of this.receivers) {
      if (until === undefined) continue
      if (until <= now) this.receivers.delete(key)
      else this.nextRetirementExpiry = Math.min(this.nextRetirementExpiry, until)
    }
  }

  /** Returns the number of owed routes that have no receiver. */
  deliver({ routes, payload, info, id, place, before, owed }: BroadcastDelivery): number {
    this.sweepRetiredRoutes()
    let missing = 0
    for (const [i, route] of routes.entries()) {
      const known = this.receivers.get(broadcastRouteKey(route))
      if (known?.receiver === undefined) {
        if (owed && known === undefined) missing++
        continue
      }
      known.receiver.deliver({ payload, info, id, place, before: before?.[i] })
    }
    return missing
  }
}
