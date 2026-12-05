import { fullSuite, runLane } from './lane'
import { testRoom, testRoomAckTimeout, testRoomFailingBackend } from './pages/room/e2e-test'
import { testRoomLostFrames } from './pages/room/lost-e2e-test'
import { testVideoChat } from './pages/video-chat/e2e-test'

runLane({
  server: 'preview',
  stream: 'channel',
  channel: 'ws',
  suites: [fullSuite, testRoom, testRoomFailingBackend, testRoomAckTimeout, testRoomLostFrames, testVideoChat],
})
