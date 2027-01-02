import { runLane } from './lane'

runLane({ server: 'docker', stream: 'binary-inline', channel: 'sse' })
