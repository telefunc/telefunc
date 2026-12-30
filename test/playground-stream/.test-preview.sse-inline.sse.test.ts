import { runLane } from './lane'

runLane({ server: 'preview', stream: 'sse-inline', channel: 'sse', maxPayloadSize: 4 * 1024 * 1024 })
