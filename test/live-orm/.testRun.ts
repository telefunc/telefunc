export { testRun }

import { run } from '@brillout/test-e2e'
import { testLiveOrm } from './pages/live-orm/e2e-test'

function testRun(
  cmd: 'pnpm run dev' | 'pnpm run preview' | 'pnpm run preview:bun' | 'pnpm run preview:deno',
  transport: 'sse' | 'ws',
) {
  process.env.PUBLIC_ENV__CHANNEL_TRANSPORTS = JSON.stringify([transport])
  run(cmd, {
    // `vike dev` prints `Local: http://localhost:3000/`, the built server `Listening on:`.
    serverIsReadyMessage: (log) => log.includes('Listening on') || log.includes('Local:'),
    // The SSE channel tries a streaming upload, which Chromium can't make over http: and reports as a
    // `net::ERR_ALPN_NEGOTIATION_FAILED` browser error; the channel falls back to batch POSTs.
    tolerateError: (log) => transport === 'sse' && log.logText.includes('ERR_ALPN_NEGOTIATION_FAILED'),
  })
  testLiveOrm(transport)
}
