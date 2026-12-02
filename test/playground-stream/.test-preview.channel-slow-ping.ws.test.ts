import { runLane } from './lane'
import { testWireSlowPing } from './pages/channel/wire-e2e-test'

runLane({
  server: 'preview',
  stream: 'channel',
  channel: 'ws',
  channelConfig: { pingInterval: 7_000 },
  suites: [testWireSlowPing],
})
