import { runLane } from './lane'
import { testRoomLongWaits } from './pages/room/e2e-test'

// Room's tail lease and heartbeat are fixed: these tests wait them out.
runLane({ server: 'preview', stream: 'channel', channel: 'ws', additionalTimeout: 60_000, suites: [testRoomLongWaits] })
