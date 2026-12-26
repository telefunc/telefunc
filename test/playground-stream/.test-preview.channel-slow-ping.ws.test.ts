import { runLane } from './lane'
import { SLOW_PING, testWireSlowPing } from './pages/channel/wire-e2e-test'

runLane({
  server: 'preview',
  stream: 'channel',
  channel: 'ws',
  channelConfig: { pingInterval: SLOW_PING },
  suites: [testWireSlowPing],
})
