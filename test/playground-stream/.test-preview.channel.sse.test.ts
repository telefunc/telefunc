import { runLane, streamSuite } from './lane'
import { testVideoChat } from './pages/video-chat/e2e-test'

runLane({ server: 'preview', stream: 'channel', channel: 'sse', suites: [streamSuite, testVideoChat] })
