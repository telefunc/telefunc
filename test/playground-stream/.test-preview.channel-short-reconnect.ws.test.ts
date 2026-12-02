import { runLane } from './lane'
import { testWireShortReconnect } from './pages/channel/wire-e2e-test'

runLane({
  server: 'preview',
  stream: 'channel',
  channel: 'ws',
  channelConfig: { reconnectTimeout: 2_000 },
  suites: [testWireShortReconnect],
})
