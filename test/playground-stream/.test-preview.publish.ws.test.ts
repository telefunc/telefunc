import { runLane } from './lane'
import { testPublishStartup } from './pages/publish/e2e-test'
import { testRoomListenerContext } from './pages/room/e2e-test'

runLane({
  server: 'preview',
  stream: 'channel',
  channel: 'ws',
  asyncContext: true,
  channelConfig: { maxMemory: 2 * 1024 * 1024 },
  suites: [testRoomListenerContext, testPublishStartup],
})
