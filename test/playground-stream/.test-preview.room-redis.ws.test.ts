import { runLane } from './lane'
import { testPublishHold } from './pages/publish/e2e-test'
import { testBroadcastRedisPublishLimit, testBroadcastRedisSubscriberDropped } from './pages/publish/redis-e2e-test'
import {
  ROOM_CHANNEL_CONFIG,
  testRoom,
  testRoomPublishHold,
  testRoomRedisPublishLimit,
  testRoomRedisSubscriberDropped,
  testRoomRedisOrderStartsOver,
  testRoomStaleRead,
} from './pages/room/e2e-test'

// Room on the compose stack's Redis. testRoomFailingBackend() stays with the in-memory lanes: a server with Redis
// installs no failing backend to inject its store faults.
runLane({
  server: 'preview',
  stream: 'channel',
  channel: 'ws',
  channelConfig: ROOM_CHANNEL_CONFIG,
  redisStack: true,
  suites: [
    testRoom,
    testPublishHold,
    testRoomPublishHold,
    testRoomRedisSubscriberDropped,
    testRoomRedisOrderStartsOver,
    testBroadcastRedisSubscriberDropped,
    testBroadcastRedisPublishLimit,
    testRoomRedisPublishLimit,
    testRoomStaleRead,
  ],
})
