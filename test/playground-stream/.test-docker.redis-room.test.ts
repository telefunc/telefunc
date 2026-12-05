import { runLane } from './lane'
import {
  testRedisAcrossServers,
  testRedisInstallAgain,
  testRedisOutages,
  testRedisRoomCrossInstance,
  testServerCrash,
} from './pages/room/e2e-cross-instance'
import { testRoomMetaReads } from './pages/room/e2e-test'

// testServerCrash() waits up to three minutes for a crashed server's member to leave, and its next test over two
// minutes for a departing record to expire.
runLane({
  server: 'docker',
  stream: 'channel',
  channel: 'sse',
  additionalTimeout: 3 * 60_000,
  suites: [
    testRedisRoomCrossInstance,
    testRedisAcrossServers,
    testRedisInstallAgain,
    // Before the tests that restart a container: one that starts changes the host's network, which aborts the page's
    // requests in flight (net::ERR_NETWORK_CHANGED).
    testRoomMetaReads,
    testRedisOutages,
    testServerCrash,
  ],
})
