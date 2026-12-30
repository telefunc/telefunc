import { runLane } from './lane'

runLane({ server: 'preview', stream: 'sse-inline', channel: 'ws', maxPayloadSize: 4 * 1024 * 1024 })
