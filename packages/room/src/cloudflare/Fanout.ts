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

  /** Hands off a frame once per session DO; for owed deliveries, waits for them to take it. */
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
