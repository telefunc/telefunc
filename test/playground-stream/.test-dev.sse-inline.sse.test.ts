import { runLane } from './lane'

runLane({ server: 'dev', stream: 'sse-inline', channel: 'sse' })
