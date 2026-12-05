import { runLane } from './lane'
import { SLOW_POST_THROTTLE, testSlowPost } from './pages/channel/slow-post-e2e-test'

runLane({
  server: 'preview',
  stream: 'channel',
  channel: 'sse',
  channelConfig: { sseFlushThrottle: SLOW_POST_THROTTLE },
  suites: [testSlowPost],
})
