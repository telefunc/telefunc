import { runLane } from './lane'
import { ROOM_CHANNEL_CONFIG, testRoom, testRoomAckTimeout, testRoomFailingBackend } from './pages/room/e2e-test'
import { testRoomLostFrames } from './pages/room/lost-e2e-test'

runLane({
  server: 'preview',
  stream: 'channel',
  channel: 'ws',
  channelConfig: ROOM_CHANNEL_CONFIG,
  suites: [testRoom, testRoomFailingBackend, testRoomAckTimeout, testRoomLostFrames],
})
