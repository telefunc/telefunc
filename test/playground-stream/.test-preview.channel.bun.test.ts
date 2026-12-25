import { fullSuite, runLane } from './lane'
import { testBacklog } from './pages/backlog/e2e-test'

runLane({ server: 'preview', runtime: 'bun', stream: 'channel', channel: 'ws', suites: [fullSuite, testBacklog] })
