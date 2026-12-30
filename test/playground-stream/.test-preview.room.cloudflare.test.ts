import { runLane } from './lane'
import { ROOM_CHANNEL_CONFIG, testRoom } from './pages/room/e2e-test'

runLane({
  server: 'preview',
  runtime: 'cloudflare',
  stream: 'channel',
  channel: 'ws',
  channelConfig: ROOM_CHANNEL_CONFIG,
  suites: [testRoom],
})
