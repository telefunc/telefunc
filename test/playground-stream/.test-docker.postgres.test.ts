import { runLane } from './lane'
import { testAcrossServers, testBroadcastCrossInstance, testRoomCrossInstance } from './pages/room/e2e-cross-instance'

runLane({
  server: 'docker',
  stream: 'channel',
  channel: 'sse',
  compose: 'postgres',
  additionalTimeout: 2 * 60_000,
  suites: [testRoomCrossInstance, testBroadcastCrossInstance, testAcrossServers],
})
