import { fullSuite, runLane } from './lane'
import { testRoomGuard } from './pages/room/e2e-test'

runLane({
  server: 'preview',
  runtime: 'cloudflare',
  stream: 'channel',
  channel: 'sse',
  suites: [fullSuite, testRoomGuard],
})
