import { runLane } from './lane'
import { testMaxMemory } from './pages/channel/max-memory-e2e-test'

runLane({
  server: 'preview',
  stream: 'channel',
  channel: 'ws',
  channelConfig: { maxMemory: 2 * 1024 * 1024 },
  suites: [testMaxMemory],
})
