import { describe, expect, it, onTestFinished, vi } from 'vitest'
import { stringify } from '@brillout/json-serializer/stringify'
import { serve } from './telefunc.js'
import { shield } from './shield.js'
import type { Telefunctions } from './runTelefunc/telefunctions.js'

// After an e2e build, `node_modules` points to that app's server entry, whose `.telefunc.js` files would replace these.
vi.mock('@brillout/vite-plugin-server-entry/runtime', () => ({ importServerProductionEntry: async () => false }))

const call = (body: unknown, telefunctions?: Telefunctions) =>
  serve({
    url: '/_telefunc',
    method: 'POST',
    headers: { 'content-type': 'text/plain', 'x-telefunc-request': 'txt' },
    body: stringify(body),
    telefunctions,
  })

describe('serve({ telefunctions })', () => {
  const telefunctions = {
    getTime: async () => 12345,
    repeat: shield([shield.type.string, shield.type.number], async (text: string, times: number) => text.repeat(times)),
  }

  it('validates arguments with shield(), given its type arguments in either order, and refuses them without', async () => {
    expect(await (await call({ name: 'repeat', args: ['ab', 2] }, telefunctions)).getBody()).toContain('abab')
    const consoleError = vi.spyOn(console, 'error').mockImplementation(() => {})
    onTestFinished(() => consoleError.mockRestore())
    expect((await call({ name: 'repeat', args: [2, 3] }, telefunctions)).statusCode).toBe(422)
    expect((await call({ name: 'getTime', args: ['x'] }, telefunctions)).statusCode).toBe(422)
    const order = async (sku: string, quantity: number) => `${quantity} ${sku}`
    type Args = [sku: string, quantity: number]
    const typed = {
      shieldFirst: shield<Args, Args, typeof order>([shield.type.string, shield.type.number], order),
      shieldLast: shield<Args, Args, typeof order>(order, [shield.type.string, shield.type.number]),
    }
    for (const name of ['shieldFirst', 'shieldLast']) {
      expect(await (await call({ name, args: ['A', 3] }, typed)).getBody()).toContain('3 A')
    }
  })

  it('answers 400 to what it was not passed', async () => {
    const consoleError = vi.spyOn(console, 'error').mockImplementation(() => {})
    onTestFinished(() => consoleError.mockRestore())
    for (const body of [
      { name: 'constructor', args: [] },
      { name: 'toString', args: [] },
      { name: 'missing', args: [] },
      { file: 'getTime', name: 'getTime', args: [] },
      { file: '/pages/todo.telefunc.ts', name: 'getTime', args: [] },
    ]) {
      expect((await call(body, telefunctions)).statusCode).toBe(400)
    }
    expect((await call({ name: 'getTime', args: [] })).statusCode).toBe(400)
  })
})
