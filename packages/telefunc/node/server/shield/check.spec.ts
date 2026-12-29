import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'
import { hasProp } from '../../../utils/hasProp.js'
import { ServerBroadcast } from '../../../wire-protocol/channel/server/ServerBroadcast.js'
import { ProtocolViolationError } from '../../../wire-protocol/wire/protocolViolation.js'
import { onBug } from '../runTelefunc/onBug.js'
import { handleTelefunctionBug } from '../runTelefunc/validateTelefunctionError.js'
import { config } from '../serverConfig.js'
import { serve } from '../telefunc.js'
import { shield } from '../shield.js'
import { callReturnedFunction } from './callReturnedFunction.js'
import { setShields, setUnchecked } from './telefunctionTypes.js'
import { ValueShield } from './ValueShield.js'
import { ShieldRefusal } from './ShieldRefusal.js'
import { ShieldedType } from './types/ShieldedType.js'
import { scalars } from './types/scalars.js'
import { TypeTable, type Entry } from './types/TypeTable.js'

vi.mock('@brillout/vite-plugin-server-entry/runtime', () => ({ importServerProductionEntry: async () => false }))

const environment = vi.hoisted(() => ({ isProduction: true }))
vi.mock('../../../utils/isProduction.js', () => ({ isProduction: () => environment.isProduction }))

let log: string[]
beforeEach(() => {
  log = []
  environment.isProduction = true
  vi.spyOn(console, 'error').mockImplementation((message) => void log.push(String(message)))
})
afterEach(() => void vi.restoreAllMocks())

/** The telefunction of the first entry of `table`: what the build writes for `(...args) => Promise<unknown>` */
function withArgs(table: Entry[], telefunction = async (..._args: unknown[]): Promise<unknown> => 'done') {
  setShields(JSON.stringify([...table, { kind: 'shielded', value: 'function', shields: { args: 0 } }]), [
    [telefunction, table.length],
  ])
  return telefunction
}

/** What a function that `onCall()` returned answers a page that calls it with `args` */
async function callReturned(
  fn: Function,
  args: unknown,
  valueShield = new ValueShield({ telefunctionName: 'onCall' }),
) {
  return await callReturnedFunction(fn, args, valueShield)
}

/** What the server answers a page that sends `args`, as JSON */
async function call(telefunction: (...args: any[]) => Promise<unknown>, args: string) {
  const { statusCode, body } = await serve({
    url: '/_telefunc',
    method: 'POST',
    headers: { 'content-type': 'text/plain', 'x-telefunc-request': 'txt' },
    body: `{"name":"onCall","args":${args}}`,
    telefunctions: { onCall: telefunction },
  })
  return { statusCode, body }
}

describe('a call of a page', () => {
  it('is refused without telling the page why, which the log does', async () => {
    const onCall = withArgs([
      { kind: 'list', first: [1] },
      { kind: 'object', fields: { ids: 2, name: 'string' } },
      { kind: 'list', first: [], rest: 'number' },
    ])
    expect((await call(onCall, '[{"ids":[1,2],"name":"a"}]')).statusCode).toBe(200)
    expect(log).toEqual([])
    expect(await call(onCall, '[{"ids":[1,"secret"],"name":"a"}]')).toEqual({
      statusCode: 422,
      body: 'Shield Validation Error',
    })
    expect(log).toHaveLength(1)
    expect(log[0]).toContain('Shield Validation Error: onCall()')
    expect(log[0]).toContain('0.ids.1: Expected `number`, got `string`')
  })

  it('logs neither values nor keys that a page chose in production', async () => {
    const onCall = withArgs([
      { kind: 'list', first: [1] },
      { kind: 'object', fields: { name: 'string' } },
    ])
    const args = '[{"name":"a","secret-key":"secret-value"}]'
    await call(onCall, args)
    expect(log[0]).toContain('(a key)')
    expect(log[0]).not.toContain('secret')
    environment.isProduction = false
    await call(onCall, args)
    expect(log[1]).toContain('0.secret-key')
    expect(log[1]).toContain('secret-value')
  })

  it('takes no arguments if nothing says their types, also of a function that a telefunction returned', async () => {
    const onCall = async (...args: unknown[]) => args.length
    expect((await call(onCall, '[]')).statusCode).toBe(200)
    expect((await call(onCall, '[1]')).statusCode).toBe(422)
    expect(await callReturned(onCall, [])).toBe(0)
    await expect(callReturned(onCall, [1])).rejects.toThrow(ShieldRefusal)
    expect(log[0]).toContain('refused the arguments: Expected none, as the function has neither')
    expect(log[1]).toContain('refused the arguments of the returned function `onCall()`: Expected none')
  })
})

describe('config.shield', () => {
  afterEach(() => void (config.shield = true))

  it.each<[typeof config.shield, inDev: boolean, inProd: boolean]>([
    [true, true, true],
    [{}, true, true],
    [{ dev: false }, false, true],
    [{ prod: false }, true, false],
    [false, false, false],
  ])('%j', async (setting, inDev, inProd) => {
    const typed = withArgs([{ kind: 'list', first: ['string'] }])
    const untyped = async (_arg: unknown) => {}
    const shielded = shield(shield.type.string, async () => {})
    // The server file can set it after the telefunc files are loaded.
    config.shield = setting
    for (const [isProduction, isOn] of [
      [false, inDev],
      [true, inProd],
    ] as const) {
      environment.isProduction = isProduction
      let refusedIfOn = 200
      if (isOn) refusedIfOn = 422
      expect((await call(typed, '[1]')).statusCode).toBe(refusedIfOn)
      expect((await call(untyped, '[1]')).statusCode).toBe(refusedIfOn)
      expect((await call(shielded, '[1]')).statusCode).toBe(422)
      expect((await call(typed, '["a"]')).statusCode).toBe(200)
    }
  })

  it('also decides what a returned function takes', async () => {
    const save = async (...args: unknown[]) => args
    await expect(callReturned(save, [1])).rejects.toThrow(ShieldRefusal)
    config.shield = false
    expect(await callReturned(save, [1])).toEqual([1])
    await expect(callReturned(shield(shield.type.string, save), [1])).rejects.toThrow(ShieldRefusal)
  })

  it('is off for a telefunc file whose build says so, except for `shield()`', async () => {
    const save = async (...args: unknown[]) => args
    const shielded = shield(shield.type.string, async () => {})
    setUnchecked([save, shielded])
    expect((await call(save, '[1]')).statusCode).toBe(200)
    expect((await call(shielded, '[1]')).statusCode).toBe(422)
    expect((await call(async (_arg: unknown) => {}, '[1]')).statusCode).toBe(422)
    const unchecked = new ValueShield({ telefunctionName: 'onCall' }, true)
    expect(await callReturned(save, [1], unchecked)).toEqual([1])
    await expect(callReturned(shield(shield.type.string, save), [1], unchecked)).rejects.toThrow(ShieldRefusal)
  })
})

describe('a hostile call', () => {
  it('cannot use keys that objects inherit', async () => {
    const received: any[] = []
    const onCall = withArgs(
      [
        { kind: 'list', first: [1] },
        { kind: 'object', fields: { constructor: 2, name: 'string' } },
        { kind: 'union', members: ['string', 'undefined'] },
      ],
      async (arg) => received.push(arg),
    )
    expect((await call(onCall, '[{"name":"a"}]')).statusCode).toBe(200)
    expect(Object.keys(received[0])).toEqual(['name'])
    expect((await call(onCall, '[{"name":"a","toString":"a"}]')).statusCode).toBe(422)
    expect((await call(onCall, '[{"name":"a","constructor":{}}]')).statusCode).toBe(422)
  })

  it('cannot send what changes all objects once an app merges it, not even as `any`', async () => {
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
    // Words like others
    const words = { constructor: 2, prototype: 1, text: '{"__proto__":{}}' }
    expect((await call(onCall, JSON.stringify([words]))).statusCode).toBe(200)
    expect(received).toEqual([words])
  })

  it('leaves nothing in what the telefunction gets, wherever it is', async () => {
    const t = shield.type
    const received: unknown[] = []
    const receive = async (arg: unknown) => void received.push(arg)
    // { object?: { a?: string }; list?: { a?: string }[]; union?: { a?: string } | { b?: string }; record?: Record<string, { a?: string }> }
    const typed = withArgs(
      [
        { kind: 'list', first: [1] },
        { kind: 'object', fields: { object: 2, list: 3, union: 4, record: 5 } },
        { kind: 'union', members: [6, 'undefined'] },
        { kind: 'union', members: [7, 'undefined'] },
        { kind: 'union', members: [6, 8, 'undefined'] },
        { kind: 'union', members: [9, 'undefined'] },
        { kind: 'object', fields: { a: 10 } },
        { kind: 'list', first: [], rest: 6 },
        { kind: 'object', fields: { b: 10 } },
        { kind: 'object', fields: {}, indexes: [{ key: 'string', value: 6 }] },
        { kind: 'union', members: ['string', 'undefined'] },
      ],
      receive,
    )
    const [a, b] = [{ a: t.optional(t.string) }, { b: t.optional(t.string) }]
    const fields = { object: t.optional(a), list: t.optional(t.array(a)), union: t.optional(t.or(a, b)) }
    const shielded = shield({ ...fields, record: t.optional(t.object(a)) }, receive)
    const inPlaces: [string, unknown][] = [
      ['{"object":{ATTACK}}', { object: {} }],
      ['{"list":[{ATTACK}]}', { list: [{}] }],
      ['{"union":{ATTACK}}', { union: {} }],
      ['{"record":{"key":{ATTACK}}}', { record: { key: {} } }],
    ]
    for (const [place, clean] of [['{ATTACK}', {}] as const, ...inPlaces]) {
      const args = `[${place.replace('ATTACK', '"constructor":{"isAdmin":true}')}]`
      expect((await call(typed, args)).statusCode, args).toBe(422)
      expect((await call(shielded, args)).statusCode, args).toBe(200)
      expect(received.pop(), args).toStrictEqual(clean)
    }
    // As the key of a `Record`
    const record = { constructor: { a: 'b' } }
    expect((await call(shield(t.object(a), receive), JSON.stringify([record]))).statusCode).toBe(200)
    expect(received.pop()).toEqual(record)
    // TypeScript has no type for these: an app that compares them with a limit finds none above it.
    const onDate = withArgs([{ kind: 'list', first: ['date'] }])
    const onNumber = withArgs([{ kind: 'list', first: ['number'] }])
    const row: Entry = { kind: 'template', texts: ['row_', ''], placeholders: ['number'] }
    const onRow = withArgs([{ kind: 'list', first: [1] }, row])
    for (const [telefunction, values] of [
      [onDate, ['!Date:abc']],
      [shield(t.date, receive), ['!Date:abc']],
      [onNumber, ['!NaN', '!Infinity', '!-Infinity']],
      [onRow, ['row_', 'row_1x', 'row_1e999', 'row_Infinity']],
    ] as const) {
      for (const value of values) expect((await call(telefunction, `["${value}"]`)).statusCode, value).toBe(422)
    }
    expect(log.some((line) => line.includes('0: Expected `number`, got `NaN`'))).toBe(true)
    expect(received).toEqual([])
  })

  it('cannot pass what it wrote itself for a channel or an object of a package', async () => {
    const ticket = { subscribe: () => {} }
    const close = vi.fn()
    const revive = () => ({ value: ticket, close, abort() {} })
    config.extensions.push({
      name: 'tickets',
      requestTypes: [{ prefix: '!Ticket:', revive }],
      // As a page's object with a callback at `subscribe` looks
      shieldTypes: { ticket: (value) => hasProp(value, 'subscribe', 'function') },
    })
    const withTicket = withArgs([{ kind: 'list', first: ['any', 'string'] }])
    expect((await call(withTicket, '["!Ticket:{}",1]')).statusCode).toBe(422)
    expect(close).toHaveBeenCalledOnce()

    for (const [name, status] of [
      ['channel', 422],
      ['broadcast', 422],
      ['instance', 200],
      ['ticket', 200],
    ] as const) {
      const onCall = withArgs([
        { kind: 'list', first: [1] },
        { kind: 'shielded', value: name, shields: {} },
      ])
      const callback = JSON.stringify(`!TelefuncFunction:{"channelId":"callback-${name}"}`)
      const stream = JSON.stringify(`!TelefuncStream:{"channelId":"stream-${name}"}`)
      const written = [
        '{"isAdmin":true}',
        '["a"]',
        '"!Map:[]"',
        '"!Date:2026-01-01"',
        `{"subscribe":${callback}}`,
        stream,
      ]
      for (const value of written) expect((await call(onCall, `[${value}]`)).statusCode, `${name} ${value}`).toBe(422)
      expect((await call(onCall, '["!Ticket:{}"]')).statusCode, name).toBe(status)
    }
  })

  it('reports the first surplus argument', async () => {
    const onCall = withArgs([{ kind: 'list', first: ['string'] }])
    expect((await call(onCall, '["a",1,false]')).statusCode).toBe(422)
    expect(log[0]).toContain(' 1: Unexpected `number`')
  })

  it('takes no longer with each level of a union whose members look alike', async () => {
    const twins: Entry[] = [
      { kind: 'list', first: [1] },
      { kind: 'union', members: [2, 3] },
      { kind: 'object', fields: { child: 4, a: 5 } },
      { kind: 'object', fields: { child: 4, b: 5 } },
      { kind: 'union', members: [1, 'undefined'] },
      { kind: 'union', members: ['string', 'undefined'] },
    ]
    const nest = (innermost: string) => `[${'{"child":'.repeat(200)}${innermost}${'}'.repeat(200)}]`
    const onCall = withArgs(twins)
    expect((await call(onCall, nest('{"a":"x"}'))).statusCode).toBe(200)
    expect((await call(onCall, nest('{"c":"x"}'))).statusCode).toBe(422)
  })

  it('takes no longer with each level to find a callback in such a union, also where a shield() checks the call', async () => {
    const twins: Entry[] = [
      { kind: 'list', first: [1] },
      { kind: 'union', members: [3, 4] },
      { kind: 'union', members: [5, 6] },
      { kind: 'object', fields: { child: 7, cb: 8 } },
      { kind: 'object', fields: { child: 9, cb: 8 } },
      { kind: 'object', fields: { child: 7, cb: 8 } },
      { kind: 'object', fields: { child: 9, cb: 8 } },
      { kind: 'union', members: [1, 'undefined'] },
      { kind: 'union', members: [10, 'undefined'] },
      { kind: 'union', members: [2, 'undefined'] },
      { kind: 'shielded', value: 'function', shields: { return: 'string' } },
    ]
    const nest = (channelId: string) => {
      const callback = JSON.stringify(`!TelefuncFunction:{"channelId":"${channelId}"}`)
      return `[${'{"child":'.repeat(200)}{"cb":${callback}}${'}'.repeat(200)}]`
    }
    expect((await call(withArgs(twins), nest('typed'))).statusCode).toBe(200)
    const shielded = shield(shield.type.any, async () => {})
    expect((await call(withArgs(twins, shielded), nest('shielded'))).statusCode).toBe(200)
  })

  it('nested deeper than the call stack is refused', async () => {
    const list: Entry[] = [
      { kind: 'list', first: [1] },
      { kind: 'list', first: [], rest: 1 },
    ]
    const nested = `${'['.repeat(100_000)}${']'.repeat(100_000)}`
    for (const onCall of [
      withArgs(list),
      withArgs([{ kind: 'list', first: ['any'] }]),
      shield(shield.type.array(shield.type.any), async () => {}),
    ]) {
      expect([400, 422]).toContain((await call(onCall, `[${nested}]`)).statusCode)
    }
  }, 30_000)
})

describe('what a page sends to a function or a channel', () => {
  it('is no bug of the app, whatever it is', async () => {
    const bugs: unknown[] = []
    onBug((err) => bugs.push(err))
    const valueShield = new ValueShield({ telefunctionName: 'onCall' })
    const shielded = shield(shield.type.string, async () => {})
    for (const args of [0, {}, 'ab', new Map([['a', 1]])]) {
      await expect(callReturned(async () => {}, args)).rejects.toThrow(ProtocolViolationError)
      await expect(callReturned(shielded, args)).rejects.toThrow(ProtocolViolationError)
    }
    const chat = new ServerBroadcast<string>({ key: 'chat' })
    valueShield.addType(new ShieldedType(scalars.instance, () => scalars.string))
    chat._shield = valueShield
    for (const text of ['{', '["!BigInt:x"]']) {
      expect(() => chat._onPagePublish(text)).toThrow(ProtocolViolationError)
    }
    handleTelefunctionBug(new ProtocolViolationError('sent by a page'))
    expect(bugs).toEqual([])
  })

  const callback = JSON.stringify('!TelefuncFunction:{"channelId":"a"}')
  const otherCallback = JSON.stringify('!TelefuncFunction:{"channelId":"b"}')

  it('revives callbacks in a list and a map', async () => {
    // (a: { cb: () => number }[], b: Map<string, () => string>)
    const table: Entry[] = [
      { kind: 'list', first: [1, 4] },
      { kind: 'list', first: [], rest: 2 },
      { kind: 'object', fields: { cb: 3 } },
      { kind: 'shielded', value: 'function', shields: { return: 'number' } },
      { kind: 'map', item: 6 },
      { kind: 'shielded', value: 'function', shields: { return: 'string' } },
      { kind: 'list', first: ['string', 5] },
    ]
    const received: any[] = []
    const onCall = withArgs(table, async (...args) => void received.push(...args))
    const map = JSON.stringify(`!Map:[["x",${otherCallback}]]`)
    expect((await call(onCall, `[[{"cb":${callback}}],${map}]`)).statusCode).toBe(200)
    expect(received[0][0].cb).toBeTypeOf('function')
    expect(received[1].get('x')).toBeTypeOf('function')
  })

  it('is of one of the types of the places that a value is at', () => {
    const valueShield = new ValueShield({ telefunctionName: 'onCall' })
    const accepts = (value: unknown) => !valueShield.refuses('data', value)
    const addType = (type: typeof scalars.string | undefined) => {
      valueShield.addType(new ShieldedType(scalars.function, () => type))
    }
    expect([valueShield.has('data'), accepts(1)]).toEqual([false, true])
    addType(scalars.string)
    expect([valueShield.has('data'), accepts('a'), accepts(1)]).toEqual([true, true, false])
    addType(scalars.number)
    expect([accepts('a'), accepts(1), accepts(true)]).toEqual([true, true, false])
    // `Channel<string> | Doc`: only one of them declares `data`
    addType(undefined)
    expect([valueShield.has('data'), accepts('a'), accepts(true)]).toEqual([true, true, false])
  })

  it('may keep what the type does not declare, in an object of the same type', () => {
    // { user: { kind: 'guest'; at: { x: number } } | { kind: 'host'; at: { y: number } }; roles?: { name: string }[] }
    const table: Entry[] = [
      { kind: 'object', fields: { user: 1, roles: 8 } },
      { kind: 'union', members: [2, 5] },
      { kind: 'object', fields: { kind: 3, at: 4 } },
      { kind: 'const', value: 'guest' },
      { kind: 'object', fields: { x: 'number' } },
      { kind: 'object', fields: { kind: 6, at: 7 } },
      { kind: 'const', value: 'host' },
      { kind: 'object', fields: { y: 'number' } },
      { kind: 'union', members: [9, 'undefined'] },
      { kind: 'list', first: [], rest: 10 },
      { kind: 'object', fields: { name: 'string' } },
      { kind: 'shielded', value: 'nonNullish', shields: { data: 0 } },
    ]
    const valueShield = new ValueShield({ telefunctionName: 'onCall' })
    valueShield.addType(new TypeTable(JSON.stringify(table)).getShielded(11))
    const guest = { kind: 'guest', at: { x: 1 }, id: 1 }
    const previous = {
      user: guest,
      roles: [
        { name: 'a', id: 1 },
        { name: 'b', id: 2 },
      ],
      id: 1,
    }
    const isAccepted = (change: object) => {
      try {
        valueShield.checkChange('data', { ...previous, ...change }, previous)
        return true
      } catch {
        return false
      }
    }

    expect(isAccepted({})).toBe(true)
    expect(isAccepted({ user: { ...guest, at: { x: 2 } } })).toBe(true)
    expect(isAccepted({ user: { ...guest, kind: 'host', at: { y: 1 } } })).toBe(true)
    expect(isAccepted({ roles: [{ name: 'c', id: 2 }, { name: 'd' }] })).toBe(true)
    expect(isAccepted({ id: 2 })).toBe(false)
    expect(isAccepted({ isAdmin: true })).toBe(false)
    expect(isAccepted({ user: { ...guest, isAdmin: true } })).toBe(false)
    expect(isAccepted({ roles: [{ name: 'c', id: 3 }] })).toBe(false)
    expect(isAccepted({ user: { ...guest, kind: 'host' } })).toBe(false)
    expect(() => valueShield.check('data', previous)).toThrow('Shield Validation Error — see server logs')
  })
})
