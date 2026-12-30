import { runLane } from './lane'

runLane({ server: 'preview', runtime: 'cloudflare', stream: 'sse-inline', channel: 'sse' })
