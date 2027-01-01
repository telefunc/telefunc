import { WIRE_VERSION } from '../../packages/telefunc/wire-protocol/constants'
import { expect, fetch, getServerUrl, test } from '@brillout/test-e2e'
import { upgradeStatus } from '../utils'
import { runPreview } from './previewTest'

runPreview('pnpm run preview')

test("the server's first request, a WebSocket handshake, is refused as `config.channel` says", async () => {
  expect(await upgradeStatus(new URL(getServerUrl()).origin, '/api/tf')).toBe(400)
})

test('telefunction call, at a URL of the app', async () => {
  const response = await fetch(`${getServerUrl()}/api/tf?wire=${WIRE_VERSION}`, {
    method: 'POST',
    headers: { 'x-telefunc-request': 'txt' },
    body: JSON.stringify({ file: '/hello.telefunc.ts', name: 'onHello', args: ['world'] }),
  })
  expect(await response.text()).toBe('{"ret":"Hello world"}')
  expect(await (await fetch(getServerUrl() + '/status')).text()).toBe('app response')
  expect((await fetch(getServerUrl() + '/api/tf/other', { method: 'POST', body: '{}' })).status).toBe(404)
})

test('telefunction call, of one the server passes in `telefunctions`', async () => {
  const response = await fetch(`${getServerUrl()}/api/tf?wire=${WIRE_VERSION}`, {
    method: 'POST',
    headers: { 'x-telefunc-request': 'txt' },
    body: JSON.stringify({ name: 'ping', args: [] }),
  })
  expect(await response.text()).toBe('{"ret":"pong"}')
})

test('a refused call logs nothing when `config.log.shieldErrors` is `false`', async () => {
  const response = await fetch(`${getServerUrl()}/api/tf?wire=${WIRE_VERSION}`, {
    method: 'POST',
    headers: { 'x-telefunc-request': 'txt' },
    body: JSON.stringify({ file: '/hello.telefunc.ts', name: 'onHello', args: [42] }),
  })
  expect(response.status).toBe(422)
  expect(await response.text()).toBe('Shield Validation Error')
})
