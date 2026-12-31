export { RoomPlane }

import {
  SharedSubscriptions,
  type BackendListener,
  type BackendSubscription,
  type SourceRules,
} from 'telefunc/__internal'
import type { RoomDriver, RoomSubscriptionSource, ServerSigns } from './contract.js'
import { roomSubscriptionSourceKey } from './laneKey.js'
import { ROOM_HEARTBEAT_INTERVAL_MS } from '../server/common/constants.js'
import { OrderedSends } from './OrderedSends.js'
import { whileAway } from './whileAway.js'
import { RoomStore } from './RoomStore.js'

type RoomPlaneOptions = { driver: RoomDriver }

const laneSources: SourceRules<RoomSubscriptionSource> = {
  key: roomSubscriptionSourceKey,
  // A room's lanes on a host reach its replica there, its demand lane the replica's exchange.
  holder: ({ roomId, inc, lane }) => {
    if (lane.kind === 'demand') return JSON.stringify([roomId, inc, 'demand'])
    return JSON.stringify([roomId, inc])
  },
}

class RoomPlane {
  private readonly driver: RoomDriver
  readonly sends = new OrderedSends()
  // Heartbeats and sweeps try each step once and come back on their own schedule.
  readonly direct: RoomStore
  /** Who is there, where the backend has servers tell it. */
  readonly signs: ServerSigns | undefined
  /** `RoomDriver.maxMessageBytes`. */
  readonly maxMessageBytes: number
  private readonly subscriptions: SharedSubscriptions<RoomSubscriptionSource>

  constructor({ driver }: RoomPlaneOptions) {
    this.driver = driver
    this.signs = driver.signs
    this.maxMessageBytes = driver.maxMessageBytes
    this.direct = new RoomStore(driver, whileAway(driver, 'once'))
    this.subscriptions = new SharedSubscriptions({ driver, sources: laneSources })
  }

  /** `RoomDriver.checkInMs`. */
  get checkInMs(): number {
    return this.driver.checkInMs ?? ROOM_HEARTBEAT_INTERVAL_MS
  }

  /** `RoomDriver.closesUnheld`. */
  get closesUnheld(): boolean {
    return this.driver.closesUnheld === true
  }

  /** `RoomDriver.serverName()`, or a new random name where the backend doesn't name servers. */
  serverName(): string {
    return this.driver.serverName?.() ?? crypto.randomUUID()
  }

  // A public call waits for the store to come back, with one timeout for all its steps.
  call<T>(work: (store: RoomStore) => Promise<T>): Promise<T> {
    return work(new RoomStore(this.driver, whileAway(this.driver, 'wait')))
  }

  subscribeLane(source: RoomSubscriptionSource, listener: BackendListener<Uint8Array>): BackendSubscription {
    // A lane carries bytes.
    return this.subscriptions.subscribe({ source, delivers: 'binary', listener })
  }

  /** `RoomDriver.relay()`: presence, which the store never sees. */
  relay(roomId: string, inc: string, payload: Uint8Array): Promise<void> {
    return this.driver.relay(roomId, inc, payload)
  }

  dispose(): void {
    this.subscriptions.dispose()
  }
}
