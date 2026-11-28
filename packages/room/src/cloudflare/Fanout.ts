export { Fanout }

import type { BroadcastDelivery, CloudflareRegions, OrderingInfo } from 'telefunc/__internal'
import { ROOM_CLOUDFLARE_PREFIX } from '../server/constants.js'
import { laneRoute } from './routes.js'

type FanoutOptions = { regions: CloudflareRegions }

/** A room authority's deliveries, in commit order, through Broadcast's regions. */
class Fanout {
  private readonly regions: CloudflareRegions

  constructor({ regions }: FanoutOptions) {
    this.regions = regions
  }

  /** Hands a frame committed on `laneKeys` to the session DO of every route, once per session DO however many of the
   *  lanes it subscribes to; the returned delivery resolves once each took it, and rejects once one failed to take
   *  it, or, where `owed`, had no receiver for it. */
  send(
    inc: string,
    laneKeys: readonly string[],
    routes: { holder: string; bucket: string }[],
    payload: Uint8Array,
    info: OrderingInfo,
    owed: boolean,
    slot?: string,
  ): Promise<void> {
    const members = new Map(routes.map(({ holder, bucket }) => [holder, { member: holder, bucket }]))
    const routed = laneKeys.map((laneKey) => laneRoute(inc, laneKey))
    const delivery: BroadcastDelivery = { routes: routed, payload, info, slot }
    if (owed) delivery.owed = true
    return this.regions.forward(ROOM_CLOUDFLARE_PREFIX + inc, delivery, members.values())
  }
}
