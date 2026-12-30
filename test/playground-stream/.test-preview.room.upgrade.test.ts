import { runLane } from './lane'
import { ROOM_CHANNEL_CONFIG, testRoom, testRoomFailingBackend } from './pages/room/e2e-test'
import { testRoomLostFrames } from './pages/room/lost-e2e-test'

runLane({
  server: 'preview',
  stream: 'channel',
  channel: 'upgrade',
  channelConfig: ROOM_CHANNEL_CONFIG,
  suites: [testRoom, testRoomFailingBackend, testRoomLostFrames],
})
