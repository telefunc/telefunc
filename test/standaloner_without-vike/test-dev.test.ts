import { expect, fetch, getServerUrl, run, test } from '@brillout/test-e2e'

run('pnpm run dev', {
  serverIsReadyMessage: (log) => log.includes('Local:') && log.includes('http://localhost:3000'),
  // `vite dev` doesn't load `server.ts`, which sets `config.disableNamingConvention`.
  tolerateError: ({ logText }) => logText.includes('We recommend to collocate'),
})

const call = { file: '/hello.telefunc.ts', name: 'onHello', args: ['world'] }

test('`vite dev` serves telefunction calls at a URL of the app', async () => {
  for (const path of ['/api/_telefunc', '/api/_telefunc?client=1']) {
    const response = await fetch(getServerUrl() + path, {
      method: 'POST',
      headers: { 'x-telefunc-request': 'txt' },
      body: JSON.stringify(call),
    })
    expect(await response.text()).toBe('{"ret":"Hello world"}')
  }
})

test("`vite dev` leaves a request without Telefunc's header to the app", async () => {
  const response = await fetch(getServerUrl() + '/_telefunc', { method: 'POST', body: JSON.stringify(call) })
  expect(response.status).toBe(404)
})
