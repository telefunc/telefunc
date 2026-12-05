import { runLane } from './lane'
import { testRoom } from './pages/room/e2e-test'

runLane({ server: 'preview', runtime: 'bun', stream: 'channel', channel: 'ws', suites: [testRoom] })
