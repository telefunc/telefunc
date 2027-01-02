import { runLane } from './lane'

runLane({ server: 'preview', runtime: 'cloudflare', stream: 'binary-inline', channel: 'upgrade' })
