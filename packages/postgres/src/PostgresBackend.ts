export { PostgresBackend }

import {
  planeKey,
  servePlane,
  isLossy,
  reportBroadcastDeliveryLost,
  type BackendReceiver,
  type BroadcastDriver,
  type BroadcastPayload,
  type BroadcastRoute,
  type DriverAttempt,
  type PublishResult,
} from 'telefunc/__internal'
import type { RoomPlaneKey } from '@telefunc/room/backend'
import { PostgresRoomDriver } from './PostgresRoomDriver.js'
import type { Connection } from './Connection.js'
import { Sends } from './Sends.js'
import { channel, Subscriptions } from './Subscriptions.js'

class PostgresBackend implements BroadcastDriver {
  readonly planes: NonNullable<BroadcastDriver['planes']> = [
    servePlane(planeKey<RoomPlaneKey>('telefunc.room.plane'), (kit) => new PostgresRoomDriver(this, kit)),
  ]
  readonly subscriptions: Subscriptions
  readonly sends: Sends

  constructor(readonly connection: Connection) {
    this.subscriptions = new Subscriptions(connection)
    this.sends = new Sends(connection, this.subscriptions)
  }

  async publish({ key, kind }: BroadcastRoute, payload: BroadcastPayload): Promise<PublishResult> {
    const lossy = isLossy(payload)
    const name = channel('broadcast', key)
    const channels = [channel(kind, key)]
    const routes = [channel('text', key), channel('binary', key)]
    const result = await this.sends.send({ name, channels, routes, kind, lossy }, payload, !lossy)
    if (result.kind !== 'accepted') throw new Error('Postgres refused a Broadcast publish.')
    return { seq: result.seq, timestamp: result.timestamp }
  }

  subscribe({ key, kind }: BroadcastRoute, receiver: BackendReceiver, holder: string): DriverAttempt {
    return this.subscriptions.subscribe(
      {
        channel: channel(kind, key),
        kind,
        reportGap: () => reportBroadcastDeliveryLost(key, 'Postgres no longer has the missed messages.'),
      },
      receiver,
      holder,
    )
  }
}
