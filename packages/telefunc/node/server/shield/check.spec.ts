import { WIRE_VERSION } from '../../../wire-protocol/constants.js'
import { afterEach, beforeEach, onTestFinished, expect, it, vi } from 'vitest'
import { hasProp } from '../../../utils/hasProp.js'
import { ServerBroadcast } from '../../../wire-protocol/channel/server/ServerBroadcast.js'
import { ProtocolViolationError } from '../../../wire-protocol/wire/protocolViolation.js'
import { load, write } from '../../shared/transformer/shields/app.fixture.js'
import { onBug } from '../runTelefunc/onBug.js'
import { handleTelefunctionBug } from '../runTelefunc/validateTelefunctionError.js'
import { config } from '../serverConfig.js'
import { serve } from '../telefunc.js'
import { shield } from '../shield.js'
import { callReturnedFunction } from './callReturnedFunction.js'
import { ValueShield } from './ValueShield.js'
import { ShieldRefusal } from './ShieldRefusal.js'
import { ShieldedType } from './types/ShieldedType.js'
import { scalars } from './types/scalars.js'

vi.mock('@brillout/vite-plugin-server-entry/runtime', () => ({ importServerProductionEntry: async () => false }))

const environment = vi.hoisted(() => ({ isProduction: true }))
vi.mock('../../../utils/isProduction.js', () => ({ isProduction: () => environment.isProduction }))

write(
  'calls.telefunc.ts',
  `import type { BroadcastChannel, ClientChannel } from '../node/server/index.js'
import type { TELEFUNC_SHIELDS } from '../node/shared/transformer/shields/compiler/shieldKey.js'
type Doc = { readonly [TELEFUNC_SHIELDS]: { data: string } }
interface Ticket extends Doc { subscribe(): void }
interface Reserved extends Ticket { seat: number }
declare global {
  namespace Telefunc {
    interface ShieldTypeMap { ticket: Ticket; reserved: Reserved }
  }
}
export async function channel(value: ClientChannel) {}
export async function broadcast(value: BroadcastChannel) {}
export async function document(value: Doc) {}
export async function pay(value: Reserved) {}
export async function save(todo: { ids: number[]; constructor?: string }) { return todo }
export async function index(values: Record<string, number>) {}
export async function tag(id: string) {}
export async function reserve(ticket: Ticket, name?: string) {}
type Tree = { child?: Tree; a?: string; cb?: () => string } | { child?: Tree; b?: string; cb?: () => string }
export async function visit(tree: Tree) {
  while (tree.child) tree = tree.child
  return Object.keys(tree)
}`,
)
const { save, index, tag, reserve, visit, channel, broadcast, document, pay } = await load('calls.telefunc.ts')

let log: string[]
beforeEach(() => {
  log = []
  environment.isProduction = true
  vi.spyOn(console, 'error').mockImplementation((message) => void log.push(String(message)))
})
afterEach(() => {
  vi.restoreAllMocks()
  config.shield = true
})

/** What the server answers a page that sends `args`, as JSON */
async function call(telefunction: (...args: any[]) => Promise<unknown>, args: string) {
  const { statusCode, body } = await serve({
    url: `/_telefunc?wire=${WIRE_VERSION}`,
    method: 'POST',
    headers: { 'content-type': 'text/plain', 'x-telefunc-request': 'txt' },
    body: `{"name":"onCall","args":${args}}`,
    telefunctions: { onCall: telefunction },
  })
  return { statusCode, body }
}

it('explains a refused call only in the server log', async () => {
  expect(await call(save, '[{"ids":[1,"a"]}]')).toEqual({ statusCode: 422, body: 'Shield Validation Error' })
  expect(log[0]).toContain('0.ids.1: Expected `number`, got `string`')
  await call(tag, '["a",1,false]')
  expect(log[1]).toContain(' 1: Unexpected `number`')
})

it('hides keys and values chosen by the page in production', async () => {
  const args = '[{"secret-key":"secret-value"}]'
  await call(index, args)
  expect(log[0]).toContain('(a key)')
  expect(log[0]).not.toContain('secret')
  // The page knows the key that it sent
  const { body } = await call(
    shield(shield.type.object(shield.type.number), async () => {}),
    args,
  )
  expect(body).toContain('"path":["secret-key"]')
  expect(log[1]).toContain('(a key)')
  expect(log[1]).not.toContain('secret')
  environment.isProduction = false
  await call(index, args)
  expect(log[2]).toContain('0.secret-key')
  expect(log[2]).toContain('secret-value')
})

it.each([
  [{}, true, 422],
  [{ dev: false }, false, 200],
  [{ dev: false }, true, 422],
  [{ prod: false }, true, 200],
  [{ prod: false }, false, 422],
  [false, true, 200],
])('applies config.shield = %j after loading the file (production %s)', async (setting, production, status) => {
  environment.isProduction = production
  config.shield = setting
  const untyped = async () => {}
  expect((await call(tag, '[1]')).statusCode).toBe(status)
  expect((await call(untyped, '[1]')).statusCode).toBe(status)
  expect((await call(shield(shield.type.string, untyped), '[1]')).statusCode).toBe(422)
})

it('an untyped returned function takes no arguments unless checks are off', async () => {
  const saveDraft = async (...args: unknown[]) => args
  const checked = new ValueShield({ telefunctionName: 'onCall' })
  expect(await callReturnedFunction(saveDraft, [], checked)).toEqual([])
  expect(() => callReturnedFunction(saveDraft, [1], checked)).toThrow(ShieldRefusal)
  expect(log[0]).toContain('returned function `saveDraft()`: Expected none')
  const unchecked = new ValueShield({ telefunctionName: 'onCall' }, true)
  expect(await callReturnedFunction(saveDraft, [1], unchecked)).toEqual([1])
  config.shield = false
  expect(await callReturnedFunction(saveDraft, [1], checked)).toEqual([1])
  const guarded = shield(shield.type.string, saveDraft)
  expect(() => callReturnedFunction(guarded, [1], checked)).toThrow(ShieldRefusal)
  expect(log.at(-1)).toContain('returned function `saveDraft()`')
})

it('reads only own fields of an argument', async () => {
  const todo = { ids: [] }
  expect(await save(todo)).toBe(todo)
  const extra = { ids: [], toString: 'a' }
  expect(await save(extra)).toStrictEqual(todo)
  expect(extra.toString).toBe('a')
  expect(await call(save, '[{"ids":[],"toString":"a"}]')).toEqual({ statusCode: 200, body: '{"ret":{"ids":[]}}' })
  expect((await call(save, '[{"ids":[],"constructor":{}}]')).statusCode).toBe(422)
})

it('refuses prototype changes even in arguments of type any and in broadcasts', async () => {
  const received: unknown[] = []
  const onCall = shield(shield.type.any, async (value) => void received.push(value))
  const chat = new ServerBroadcast({ key: 'chat' })
  const attacks = [
    '{"__proto__":{"isAdmin":true}}',
    '{"constructor":{"prototype":{"isAdmin":true}}}',
    String.raw`{"\u005f_proto__":{"isAdmin":true}}`,
  ]
  for (const attack of attacks) {
    const inMap = JSON.stringify(`!Map:[["a",${attack}]]`)
    for (const value of [attack, `{"a":[${attack}]}`, inMap, `{"a":${inMap}}`]) {
      expect((await call(onCall, `[${value}]`)).statusCode, value).toBe(400)
      expect(() => chat._onPagePublish(value), value).toThrow(ProtocolViolationError)
    }
  }
  expect(received).toEqual([])
  const words = { constructor: 2, prototype: 1, text: '{"__proto__":{}}' }
  expect((await call(onCall, JSON.stringify([words]))).statusCode).toBe(200)
  expect(received).toEqual([words])
})

it('refuses invalid dates and non-finite numbers', async () => {
  const onDate = shield(shield.type.date, async () => {})
  const onNumber = shield(shield.type.number, async () => {})
  expect((await call(onDate, '["!Date:abc"]')).statusCode).toBe(422)
  for (const value of ['!NaN', '!Infinity', '!-Infinity']) {
    expect((await call(onNumber, `["${value}"]`)).statusCode).toBe(422)
  }
  expect(log[1]).toContain('got `NaN`')
})

it('refuses imitations of channels and package objects', async () => {
  const ticket = { subscribe: () => {} }
  const close = vi.fn()
  const revive = () => ({ value: ticket, close, abort() {} })
  const reviveReserved = () => ({ value: { ...ticket, seat: 1 }, close, abort() {} })
  config.extensions.push({
    name: 'tickets',
    requestTypes: [
      { prefix: '!Ticket:', revive },
      { prefix: '!Reserved:', revive: reviveReserved },
    ],
    shieldTypes: {
      ticket: (value) => hasProp(value, 'subscribe', 'function'),
      reserved: (value) => hasProp(value, 'seat', 'number'),
    },
  })
  onTestFinished(() => void config.extensions.pop())
  expect((await call(reserve, '["!Ticket:{}",1]')).statusCode).toBe(422)
  expect(close).toHaveBeenCalledOnce()
  expect((await call(pay, '["!Reserved:{}"]')).statusCode).toBe(200)

  const cases = [
    [channel, 422],
    [broadcast, 422],
    [document, 200],
    [reserve, 200],
    [pay, 422], // A reserved ticket has a seat.
  ]
  for (const [i, [onCall, status]] of cases.entries()) {
    const callback = JSON.stringify(`!TelefuncFunction:{"channelId":"callback-${i}"}`)
    const stream = JSON.stringify(`!TelefuncStream:{"channelId":"stream-${i}"}`)
    for (const value of ['{}', `{"subscribe":${callback}}`, stream]) {
      expect((await call(onCall, `[${value}]`)).statusCode, `case ${i}`).toBe(422)
    }
    expect((await call(onCall, '["!Ticket:{}"]')).statusCode, `case ${i}`).toBe(status)
  }
})

it('accepts a callback deep in a union with overlapping members', async () => {
  const nest = (leaf: string) => `[${'{"child":'.repeat(200)}${leaf}${'}'.repeat(200)}]`
  const callback = JSON.stringify('!TelefuncFunction:{"channelId":"leaf"}')
  expect((await call(visit, nest(`{"cb":${callback}}`))).statusCode).toBe(200)
  expect(await call(visit, nest('{"a":"x","b":"y","c":"z"}'))).toEqual({ statusCode: 200, body: '{"ret":["a","b"]}' })
  expect((await call(visit, nest('{"cb":"x"}'))).statusCode).toBe(422)
})

it('refuses an argument nested deeper than the call stack', async () => {
  const nested = `${'['.repeat(100_000)}${']'.repeat(100_000)}`
  const onCall = shield(shield.type.any, async () => {})
  expect([400, 422]).toContain((await call(onCall, nested)).statusCode)
})

it('keeps malformed callback arguments and broadcasts out of onBug()', () => {
  const bugs: unknown[] = []
  onBug((err) => bugs.push(err))
  const valueShield = new ValueShield({ telefunctionName: 'onCall' })
  const fn = async () => {}
  expect(() => callReturnedFunction(fn, {}, valueShield)).toThrow(ProtocolViolationError)
  const chat = new ServerBroadcast<string>({ key: 'chat' })
  valueShield.addType(new ShieldedType(scalars.instance, () => scalars.string))
  chat._shield = valueShield
  for (const text of ['{', '["!BigInt:x"]']) {
    expect(() => chat._onPagePublish(text)).toThrow(ProtocolViolationError)
  }
  handleTelefunctionBug(new ProtocolViolationError('sent by a page'))
  expect(bugs).toEqual([])
})
