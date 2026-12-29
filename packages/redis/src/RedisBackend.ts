export { RedisBackend }

import type {
  BackendReceiver,
  BroadcastDriver,
  BroadcastPayload,
  BroadcastRoute,
  DriverAttempt,
  PublishResult,
} from 'telefunc/__internal'
import { isLossy, planeKey, reportBroadcastDeliveryLost, servePlane } from 'telefunc/__internal'
import type { RoomPlaneKey } from '@telefunc/room/backend'
import { REDIS_COMMANDS } from './commands/commands.js'
import type { Keep } from './sending/KeepBudget.js'
import { broadcastChannel, broadcastKeptKeys, broadcastSequenceKey } from './commands/keys.js'
import type { RedisConnection } from './connection/RedisConnection.js'
import { NO_LONGER_KEPT } from './subscriptions/RedisSubscriptions.js'
import { RedisRoomDriver } from './RedisRoomDriver.js'
import { OutgoingMessage } from './ordering/messageId.js'
import type { KeptMessage, SendPlace } from './sending/WaitingSends.js'

/** The installed backend: Broadcast on `connection`, and Room's driver,
 *  built on the same connection. */
class RedisBackend implements BroadcastDriver {
  readonly planes: NonNullable<BroadcastDriver['planes']> = [
    servePlane(
      planeKey<RoomPlaneKey>('telefunc.room.plane'),
      (kit) => new RedisRoomDriver({ connection: this.connection, kit }),
    ),
  ]

  constructor(readonly connection: RedisConnection) {}

  /** Publishes `payload` as it is at the call. */
  publish(route: BroadcastRoute, payload: BroadcastPayload): Promise<PublishResult> {
    const { connection } = this
    const { prefix } = connection
    const lossy = isLossy(payload)
    const message = new OutgoingMessage(lossy)
    let owned: string | Buffer
    if (typeof payload === 'string') owned = payload
    else owned = Buffer.from(payload)
    let keep: Keep | null = null
    let size: number | undefined
    if (!lossy) {
      size = Buffer.byteLength(owned)
      keep = connection.kept.keep(size)
    }
    let kept: KeptMessage<PublishResult> | null = null
    if (keep !== null && keep.listBytes > 0) {
      kept = {
        lane: () => ({
          kind: route.kind,
          order: broadcastSequenceKey(prefix, route.key),
          kept: broadcastKeptKeys(prefix, route),
        }),
        answer: (ordering) => ordering,
      }
    }
    let turn: 'package' | 'free' = 'package'
    if (lossy) turn = 'free'
    return connection.sends.send({
      place: () => broadcastSendPlace(prefix, route),
      bytes: () => size ?? Buffer.byteLength(owned),
      outlastsOutage: !lossy,
      turn,
      run: (redis) => redis.run(REDIS_COMMANDS.publish, { route, payload: owned, message, keep }),
      message,
      kept,
    })
  }

  subscribe(route: BroadcastRoute, receiver: BackendReceiver, holder: string): DriverAttempt {
    const channel = broadcastChannel(this.connection.prefix, route)
    return this.connection.subscriptions.subscribe({
      channel,
      broadcastKey: route.key,
      invalidationChannel: null,
      frames: {
        fanIn: false,
        placed: true,
        text: route.kind === 'text',
        lanesEndWithMembers: false,
      },
      laneChannel: null,
      ordering: (on) => this.connection.run(REDIS_COMMANDS.broadcastStart, route, on),
      readKept: (_lane, after) =>
        this.connection.run(REDIS_COMMANDS.keptAfter, {
          keys: broadcastKeptKeys(this.connection.prefix, route),
          after,
        }),
      receiver,
      reportGap: () => reportBroadcastDeliveryLost(route.key, NO_LONGER_KEPT),
      holder,
    })
  }
}

/** A key's two kinds share its order, so a publish of either waits behind the
 *  key's waiting ones; only Redis's refusal of its own kind's subscription fails
 *  it, as only that one would miss it. */
function broadcastSendPlace(prefix: string, { key, kind }: BroadcastRoute): SendPlace {
  const text = broadcastChannel(prefix, { key, kind: 'text' })
  const binary = broadcastChannel(prefix, { key, kind: 'binary' })
  let own = binary
  if (kind === 'text') own = text
  return { queue: text, channels: [text, binary], failsOn: [own] }
}
