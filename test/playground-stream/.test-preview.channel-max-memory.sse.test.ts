import { runLane } from './lane'
import { MAX_MEMORY, testMaxMemory } from './pages/channel/max-memory-e2e-test'
import { testRoomSmallMemory } from './pages/room/e2e-test'

runLane({
  server: 'preview',
  stream: 'channel',
  channel: 'sse',
  channelConfig: { maxMemory: MAX_MEMORY },
  // Lets a page send more than `maxMemory`.
  maxPayloadSize: 2 * MAX_MEMORY,
  suites: [testMaxMemory, testRoomSmallMemory],
})
