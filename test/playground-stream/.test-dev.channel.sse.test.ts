import { runLane, streamSuite } from './lane'

runLane({ server: 'dev', stream: 'channel', channel: 'sse', suites: [streamSuite] })
