export { BroadcastPlane }

import {
  SharedSubscriptions,
  type BackendSubscription,
  type SourceRules,
  type SubscriptionBinding,
} from './SharedSubscriptions.js'
import type { BackendListener, BroadcastDriver, BroadcastPayload, BroadcastRoute, PublishResult } from './driver.js'
import type { BroadcastKind } from '../wire/payloads.js'
import type { ChannelPublishAck } from '../channel/channel.js'
import { broadcastRouteKey } from './routeKey.js'
import { assertDriverOrdering } from './driverOrdering.js'
import { isPromise } from '../../utils/isPromise.js'

type BroadcastPlaneOptions = {
  driver: BroadcastDriver
  /** Whether `plane` is still the one Broadcast publishes on: a transport may replace it. */
  isCurrent: (plane: BroadcastPlane) => boolean
}

type PlaneSubscribeOptions<Kind extends BroadcastKind> = {
  route: BroadcastRoute<Kind>
  listener: BackendListener<BroadcastPayload<Kind>>
  binding?: SubscriptionBinding
}

const broadcastSources: SourceRules<BroadcastRoute> = {
  key: broadcastRouteKey,
  // A route's subscriptions on a host reach its listeners.
  holder: broadcastRouteKey,
}

/** What core consumes: Broadcast on a driver, its publishes checked, its subscriptions shared by route and host. */
class BroadcastPlane {
  private readonly driver: BroadcastDriver
  private readonly subscriptions: SharedSubscriptions<BroadcastRoute>
  private readonly isCurrent: (plane: BroadcastPlane) => boolean

  constructor({ driver, isCurrent }: BroadcastPlaneOptions) {
    this.driver = driver
    this.isCurrent = isCurrent
    this.subscriptions = new SharedSubscriptions({ driver, sources: broadcastSources })
  }

  /** Publishes `payload` as it is at the call. */
  publish<Kind extends BroadcastKind>(
    route: BroadcastRoute<Kind>,
    payload: BroadcastPayload<Kind>,
  ): ChannelPublishAck | Promise<ChannelPublishAck> {
    const result = this.driver.publish(route, payload)
    return isPromise(result) ? result.then((receipt) => toAck(route.key, receipt)) : toAck(route.key, result)
  }

  subscribe<Kind extends BroadcastKind>({
    route,
    listener,
    binding,
  }: PlaneSubscribeOptions<Kind>): BackendSubscription {
    return this.subscriptions.subscribe({
      source: route,
      delivers: route.kind,
      listener: this.fromNow(listener),
      binding,
    })
  }

  /** `listener`, which gets only what is published from now on: the in-memory backend may still hold publishes made
   *  before, which it fixed the recipients of as they were made. A plane that replaced this one holds none of them. */
  fromNow<Listener extends (a: never, b: never) => unknown>(listener: Listener): Listener {
    let pending: BroadcastPlane | null = this
    const gated = this.driver.afterQueued?.(() => {
      pending = null
    })
    if (!gated) return listener
    // Skipped, it answers nothing, as a listener may.
    return ((a: never, b: never) =>
      pending !== null && pending.isCurrent(pending) ? undefined : listener(a, b)) as Listener
  }

  dispose(): void {
    this.subscriptions.dispose()
  }
}

/** The driver's receipt as the public ack, carrying its key like a subscriber's `info`. */
function toAck(key: string, result: PublishResult): ChannelPublishAck {
  assertDriverOrdering(result)
  return { key, seq: result.seq, timestamp: result.timestamp }
}
