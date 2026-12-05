import { runLane } from './lane'

runLane({ server: 'preview', runtime: 'cloudflare', stream: 'channel', channel: 'sse' })
