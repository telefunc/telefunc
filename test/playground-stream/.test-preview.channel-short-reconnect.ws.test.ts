import { runLane } from './lane'
import { SHORT_RECONNECT } from './pages/channel/e2e-test'
import { testWireShortReconnect } from './pages/channel/wire-e2e-test'
import { testFileDownloadPageGone } from './pages/file-download/e2e-test'
import { testYjsLostConnection } from './pages/yjs/e2e-test'

runLane({
  server: 'preview',
  stream: 'channel',
  channel: 'ws',
  channelConfig: { reconnectTimeout: SHORT_RECONNECT },
  suites: [testWireShortReconnect, testFileDownloadPageGone, testYjsLostConnection],
})
