import { runLane } from './lane'

runLane({ server: 'dev', stream: 'channel', channel: 'sse' })
