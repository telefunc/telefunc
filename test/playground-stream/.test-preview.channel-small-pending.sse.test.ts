import { runLane } from './lane'
import { testSmallPending } from './pages/channel/small-pending-e2e-test'

runLane({
  server: 'preview',
  stream: 'channel',
  channel: 'sse',
  channelConfig: { maxMemory: 2 * 1024 * 1024 },
  suites: [testSmallPending],
})
