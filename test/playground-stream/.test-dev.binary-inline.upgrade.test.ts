import { runLane } from './lane'

runLane({ server: 'dev', stream: 'binary-inline', channel: 'upgrade' })
