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

type BroadcastPlaneOptions = { driver: BroadcastDriver }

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

  constructor({ driver }: BroadcastPlaneOptions) {
    this.driver = driver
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
    const published = this.driver.published?.(route.key) ?? 0
    if (published === 0) return this.subscriptions.subscribe({ source: route, delivers: route.kind, listener, binding })
    // A consumer gets only what is published after it subscribed, as the driver fixed each publish's recipients.
    return this.subscriptions.subscribe({
      source: route,
      delivers: route.kind,
      listener: (payload, ordering) => {
        if (ordering.seq > published) listener(payload, ordering)
      },
      binding,
    })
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
