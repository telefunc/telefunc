import { runLane } from './lane'
import {
  testRedisBroadcastCrossInstance,
  testRedisClusterReshard,
  testRedisRoomCrossInstance,
} from './pages/room/e2e-cross-instance'
import { testRoomMetaReads } from './pages/room/e2e-test'

// The playgrounds start once the stack's Redis Cluster has formed.
runLane({
  server: 'docker',
  stream: 'channel',
  channel: 'sse',
  compose: 'redis-cluster',
  additionalTimeout: 5 * 60_000,
  suites: [testRedisRoomCrossInstance, testRedisBroadcastCrossInstance, testRedisClusterReshard, testRoomMetaReads],
})
