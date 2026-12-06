import '../async_hooks.js'
import { expect, it } from 'vitest'
import { stringify } from '@brillout/json-serializer/stringify'
import { serve } from '../telefunc.js'
import { shield } from '../shield.js'
import { getContext, provideTelefuncContext } from '../context/getContext.js'
import { schema } from './schemas.fixture.js'

// Its own file, so its own process: importing `telefunc/async_hooks` turns on the AsyncLocalStorage context for good.

it('lets a validator and the telefunction read getContext() after an await', async () => {
  const tick = () => new Promise((resolve) => setTimeout(resolve, 1))
  const greeting = () => getContext<{ greeting: string }>().greeting
  const greet = shield(
    schema<string>(async (value) => {
      await tick()
      return { value: `${value}, ${greeting()}` }
    }),
    async (text) => {
      await tick()
      return `${text}! ${greeting()}`
    },
  )
  const res = await serve({
    url: '/_telefunc',
    method: 'POST',
    headers: { 'content-type': 'text/plain', 'x-telefunc-request': 'txt' },
    body: stringify({ file: '', name: 'greet', args: ['Alice'] }),
    telefunctions: { greet },
    context: { greeting: 'welcome' },
  })
  expect(await res.getBody()).toContain('Alice, welcome! welcome')
  expect(await provideTelefuncContext({ greeting: 'hi' }, () => greet('Bob'))).toBe('Bob, hi! hi')
})
