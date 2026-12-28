import { expect, getServerUrl, run, test } from '@brillout/test-e2e'
import { createClient } from 'telefunc/client'

run('pnpm run dev', { serverIsReadyMessage: 'Ready on' })

test('a call and its channel', async () => {
  const api = createClient({ url: getServerUrl() + '/_telefunc' })
  const channel = await api.onEcho('Hello ')
  const answer = new Promise((resolve) => channel.listen(resolve))
  channel.send('Ada')
  expect(await answer).toBe('Hello Ada')
  await channel.close()
})
