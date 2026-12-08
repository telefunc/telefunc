import { expect, it, vi } from 'vitest'
import { stringify } from '@brillout/json-serializer/stringify'
import { serve } from './telefunc.js'
import { config } from './serverConfig.js'

// In a file of its own: the config it sets stays for the rest of the process.
it('answers 400 to a call of a `.telefunc.js` file once the app has none left', async () => {
  config.root = '/app'
  config.telefuncFiles = []
  const consoleError = vi.spyOn(console, 'error').mockImplementation(() => {})
  const res = await serve({
    url: '/_telefunc',
    method: 'POST',
    headers: { 'content-type': 'text/plain', 'x-telefunc-request': 'txt' },
    body: stringify({ file: '/pages/todo.telefunc.ts', name: 'onLoad', args: [] }),
    telefunctions: { getTime: async () => 12345 },
  })
  expect(res.statusCode).toBe(400)
  consoleError.mockRestore()
})
