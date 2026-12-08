import { describe, expect, it, onTestFinished, vi } from 'vitest'
import { stringify } from '@brillout/json-serializer/stringify'
import { serve } from './telefunc.js'
import { shield } from './shield.js'
import { registerTelefunction } from './runTelefunc/loadTelefuncFilesUsingRegistration.js'
import type { Telefunctions } from './runTelefunc/telefunctions.js'
import { Telefunc } from '../../serve/node.js'
import { REQUEST_KIND_REFUSAL, refusalContentType } from '../../wire-protocol/refusal.js'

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

  it('serves to each instance its own telefunctions at the URL it is mounted on, and a registered file by its path', async () => {
    registerTelefunction(async () => 'registered', 'hello', '/hello.telefunc.ts')
    const a = new Telefunc({ telefunctions: { hello: async () => 'a' } })
    const b = new Telefunc({ telefunctions: { hello: async () => 'b' } })
    const request = (url: string, file?: string) =>
      new Request(url, {
        method: 'POST',
        headers: { 'content-type': 'text/plain', 'x-telefunc-request': 'txt' },
        body: JSON.stringify({ file, name: 'hello', args: [] }),
      })
    expect(await (await a.serve({ request: request('http://localhost/api/public') }))!.text()).toContain('"a"')
    expect(await (await b.serve({ request: request('http://localhost/api/admin') }))!.text()).toContain('"b"')
    const registered = request('http://localhost/api/public', '/hello.telefunc.ts')
    expect(await (await a.serve({ request: registered }))!.text()).toContain('"registered"')
  })

  it("leaves a request without Telefunc's header or URL parameter to the app, and refuses one with only the parameter", async () => {
    const telefunc = new Telefunc({ telefunctions })
    const body = JSON.stringify({ name: 'getTime', args: [] })
    const post = (url: string) => telefunc.serve({ request: new Request(url, { method: 'POST', body }) })
    expect(await post('http://localhost/_telefunc')).toBe(undefined)
    expect(await post('http://localhost/_telefunc?_telefunc=ws')).toBe(undefined)
    const consoleError = vi.spyOn(console, 'error').mockImplementation(() => {})
    const refused = await post('http://localhost/api?_telefunc=txt')
    consoleError.mockRestore()
    expect(refused!.status).toBe(400)
    expect(refused!.headers.get('content-type')).toBe(refusalContentType(REQUEST_KIND_REFUSAL))
  })
})
