export { RoomPlane }

import {
  assertDriverOrdering,
  BackendCall,
  SharedSubscriptions,
  type BackendListener,
  type BackendSubscription,
  type SourceRules,
} from 'telefunc/__internal'
import type { RoomDriver, RoomSubscriptionSource } from './contract.js'
import { roomSubscriptionSourceKey } from './laneKey.js'
import { ROOM_HEARTBEAT_INTERVAL_MS } from '../server/common/constants.js'
import { assert } from '../utils/assert.js'
import { RoomStore, type RoomReads } from './RoomStore.js'

type RoomPlaneOptions = { driver: RoomDriver }

const laneSources: SourceRules<RoomSubscriptionSource> = {
  key: roomSubscriptionSourceKey,
  // A room's lanes on a host reach its replica there, its demand lane the replica's exchange.
  holder: ({ roomId, inc, lane }) => {
    if (lane.kind === 'demand') return JSON.stringify([roomId, inc, 'demand'])
    return JSON.stringify([roomId, inc])
  },
}

/** What Room's server code reaches the store by: `call(work)` for a public call, whose
 *  writes are counted in its account, and `direct` for work that tells no answer; and the
 *  lane subscriptions, shared by source and host. */
class RoomPlane {
  private readonly driver: RoomDriver
  /** The store with no account: background work and its reads, and a call
   *  whose only write is its last step. */
  readonly direct: RoomStore
  private readonly subscriptions: SharedSubscriptions<RoomSubscriptionSource>

  constructor({ driver }: RoomPlaneOptions) {
    this.driver = driver
    const reads: RoomReads = {
      readHead: (roomId) => driver.readHead(roomId),
      readCells: (roomId, inc, sel) => driver.readCells(roomId, inc, sel),
      readExpiringCells: (roomId, inc, keys) => driver.readExpiringCells(roomId, inc, keys),
      readCellPages: (roomId, inc, prefix, beside) => driver.readCellPages(roomId, inc, prefix, beside),
      listRetained: (roomId, inc, of) => driver.listRetained(roomId, inc, of),
      directoryGet: (roomId) => driver.directoryGet(roomId),
      directoryList: (prefix, cursor) => driver.directoryList(prefix, cursor),
      directoryDue: () => driver.directoryDue(),
      readLaneOrder: async (roomId, inc, lane) => {
        const order = await driver.readLaneOrder(roomId, inc, lane)
        if (order !== null)
          assert(Number.isSafeInteger(order.seq) && order.seq > 0, 'A backend driver returned an invalid ordering')
        return order
      },
      readRetained: async (roomId, inc, lane) => {
        const retained = await driver.readRetained(roomId, inc, lane)
        if (retained !== null) assertDriverOrdering(retained)
        return retained
      },
    }
    this.direct = new RoomStore(driver, reads)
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

  /** The value of `work`, a public call whose steps go through `store`; its answer is
   *  read at its close (`BackendCall.run`). */
  call<T>(work: (store: RoomStore) => Promise<T>): Promise<T> {
    return BackendCall.run((account) => work(new RoomStore(this.driver, this.direct.reads, account)))
  }

  subscribeLane(source: RoomSubscriptionSource, listener: BackendListener<Uint8Array>): BackendSubscription {
    // A lane carries bytes.
    return this.subscriptions.subscribe({ source, delivers: 'binary', listener })
  }

  /** `RoomDriver.relay()`: presence, which no store or call account sees. */
  relay(roomId: string, inc: string, payload: Uint8Array): Promise<void> {
    return this.driver.relay(roomId, inc, payload)
  }

  dispose(): void {
    this.subscriptions.dispose()
  }
}
