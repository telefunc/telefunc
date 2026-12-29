import { fullSuite, runLane } from './lane'
import { testRoom } from './pages/room/e2e-test'

runLane({
  server: 'preview',
  runtime: 'cloudflare',
  stream: 'channel',
  channel: 'ws',
  suites: [fullSuite, testRoom],
})
