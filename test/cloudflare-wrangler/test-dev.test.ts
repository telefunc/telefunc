import { expect, getServerUrl, run, test } from '@brillout/test-e2e'
import { createClient, withContext } from 'telefunc/client'

run('pnpm run dev', { serverIsReadyMessage: 'Ready on' })

test('a call and its channel', async () => {
  const api = createClient({ url: getServerUrl() + '/_telefunc' })
  // Over SSE first, the page's first request may still be ending as the server stops, which Wrangler logs as an error.
  const onEcho = withContext(api.onEcho, { channel: { transports: ['ws'] } })
  const channel = await onEcho('Hello ')
  const answer = new Promise((resolve) => channel.listen(resolve))
  channel.send('Ada')
  expect(await answer).toBe('Hello Ada')
  await channel.close()
})
