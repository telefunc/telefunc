import { runLane } from './lane'

runLane({ server: 'preview', runtime: 'deno', stream: 'channel', channel: 'ws' })
