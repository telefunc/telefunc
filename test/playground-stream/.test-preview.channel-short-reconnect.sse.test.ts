import { runLane } from './lane'
import { SHORT_RECONNECT, testSseRecoveryRefused, testSseStalledChannel } from './pages/channel/e2e-test'

runLane({
  server: 'preview',
  stream: 'channel',
  channel: 'sse',
  channelConfig: { reconnectTimeout: SHORT_RECONNECT },
  suites: [testSseRecoveryRefused, testSseStalledChannel],
})
