import { runLane } from './lane'
import { testClose } from './pages/close/e2e-test'
import { testAbort } from './pages/abort/e2e-test'
import { testFunction } from './pages/function/e2e-test'

runLane({
  server: 'preview',
  adapter: 'readable',
  stream: 'binary-inline',
  channel: 'upgrade',
  suites: [() => testClose(), () => testAbort(), () => testFunction(false)],
})
