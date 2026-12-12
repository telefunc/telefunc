import { fullSuite, runLane } from './lane'
import { testRoom, testRoomFailingBackend } from './pages/room/e2e-test'
import { testRoomLostFrames } from './pages/room/lost-e2e-test'

runLane({
  server: 'preview',
  stream: 'binary-inline',
  channel: 'upgrade',
  suites: [fullSuite, testRoom, testRoomFailingBackend, testRoomLostFrames],
})
