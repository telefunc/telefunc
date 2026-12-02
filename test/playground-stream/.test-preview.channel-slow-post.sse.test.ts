import { runLane } from './lane'
import { testSlowPost } from './pages/channel/slow-post-e2e-test'

runLane({
  server: 'preview',
  stream: 'channel',
  channel: 'sse',
  channelConfig: { sseFlushThrottle: 1000 },
  suites: [testSlowPost],
})
