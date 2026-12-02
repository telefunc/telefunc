import { runLane } from './lane'
import { MAX_MEMORY, testMaxMemory } from './pages/channel/max-memory-e2e-test'

runLane({
  server: 'preview',
  stream: 'channel',
  channel: 'ws',
  channelConfig: { maxMemory: MAX_MEMORY },
  suites: [testMaxMemory],
})
