import { runLane } from './lane'
import { testSseRecoveryRefused, testSseStalledChannel } from './pages/channel/e2e-test'

runLane({
  server: 'preview',
  stream: 'channel',
  channel: 'sse',
  channelConfig: { reconnectTimeout: 2_000 },
  suites: [testSseRecoveryRefused, testSseStalledChannel],
})
