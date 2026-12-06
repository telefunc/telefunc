import { inspect } from 'node:util'
import { shield, shieldApply, shieldToHumandReadable, __applyShield } from '../shield.js'
import { config } from '../serverConfig.js'
import { serve } from '../telefunc.js'
import type { StandardSchemaV1 } from '../index.js'
import { priority, string } from './schemas.fixture.js'
import { ShieldValidationError } from '../../../shared/ShieldValidationError.js'
import { createClient } from '../../../client/createClient.js'
import { LazyBlob, LazyFile } from '../../../wire-protocol/values/LazyFile.js'
import { expect, expectTypeOf, describe, it, onTestFinished, vi } from 'vitest'

describe('shield', () => {
  it('shield - basic', () => {
    shield([shield.type.string], onNewTodoItem)
    function onNewTodoItem(_text: string) {}
    expect(shieldApply(onNewTodoItem, ['a'])).toBe(true)
    expect(shieldApply(onNewTodoItem, [1])).toBe('[root] > [tuple: element 0] is `number` but should be `string`.')
    expect(shieldApply(onNewTodoItem, [])).toBe('[root] > [tuple: element 0] is `undefined` but should be `string`.')
  })

  it('shield - with or without arguments', () => {
    const t = shield.type
    const telefunction = shield([t.string], async (text) => text)
    expect(shieldApply(telefunction, ['a'])).toBe(true)
    expect(shieldApply(telefunction, [1])).toBe('[root] > [tuple: element 0] is `number` but should be `string`.')
    const withoutArguments = shield([], async () => {})
    expect(shieldApply(withoutArguments, [])).toBe(true)
    expect(shieldApply(withoutArguments, ['a'])).toBe('[root] > [tuple: element 0] is `a` but should be `undefined`.')
  })

  it('shield - telefunction first, deprecated', () => {
    const warn = vi.spyOn(console, 'warn').mockImplementation(() => {})
    const telefunction = async (_text: string) => {}
    expect(shield(telefunction, [shield.type.string])).toBe(telefunction)
    expect(shieldApply(telefunction, ['a'])).toBe(true)
    expect(shieldApply(telefunction, [1])).toBe('[root] > [tuple: element 0] is `number` but should be `string`.')
    shield(async () => {}, [])
    expect(warn).toHaveBeenCalledOnce()
    expect(warn).toHaveBeenCalledWith(expect.stringContaining('[shield(telefunction, [...])] Deprecated'))
    warn.mockRestore()
  })

  it('replaces a legacy shield without dropping the inner built-in shield', async () => {
    const t = shield.type
    const inner = shield([t.const('ok')], async (text: string) => text)
    const outer = shield(string, inner)
    function call(text: string) {
      return serve({
        url: '/_telefunc',
        method: 'POST',
        headers: { 'content-type': 'text/plain', 'x-telefunc-request': 'txt' },
        body: JSON.stringify({ file: '', name: 'outer', args: [text] }),
        telefunctions: { outer },
      })
    }

    shield(outer, [t.const('other')])
    expect((await call('ok')).statusCode).toBe(422)
    expect((await call('other')).statusCode).toBe(422)

    shield(outer, [t.string])
    await expect(outer('other')).rejects.toBeInstanceOf(ShieldValidationError)
    expect(await outer('ok')).toBe('ok')
    expect((await call('other')).statusCode).toBe(422)
    const accepted = await call('ok')
    expect([accepted.statusCode, await accepted.getBody()]).toEqual([200, '{"ret":"ok"}'])
  })

  it('shield - validates a call made on the server', async () => {
    const t = shield.type
    const upper = shield([t.string], async (text) => text.toUpperCase())
    expect(await upper('a')).toBe('A')
    await expect(upper(1 as never)).rejects.toThrow(
      new ShieldValidationError('[root] > [tuple: element 0] is `number` but should be `string`.'),
    )
    const upload = shield([t.file, t.blob], async (file, blob) => `${file.name} ${await blob.text()}`)
    expect(await upload(new File(['a'], 'a.txt'), new Blob(['b']))).toBe('a.txt b')
    await expect(upload(new Blob(['a']) as File, new Blob(['b']))).rejects.toBeInstanceOf(ShieldValidationError)
    const rows = shield([t.string], async function* (text) {
      yield text
    })
    for await (const row of rows('a')) expect(row).toBe('a')
    await expect(rows(1 as never).next()).rejects.toBeInstanceOf(ShieldValidationError)
  })

  it('rejects async calls and generator reads when an extension verifier throws', async () => {
    const error = new Error('Verifier failed')
    const extension = {
      name: 'test-throwing-verifier',
      shieldTypes: {
        throwingVerifier: () => {
          throw error
        },
      },
    }
    config.extensions.push(extension)
    onTestFinished(() => {
      config.extensions.splice(config.extensions.indexOf(extension), 1)
      Reflect.deleteProperty(shield.type, 'throwingVerifier')
    })
    const { throwingVerifier } = shield.type as typeof shield.type & { throwingVerifier: string }
    const echo = shield([throwingVerifier], async (text) => text)
    const rows = shield([throwingVerifier], async function* (text) {
      yield text
    })

    const pending = echo('x')
    expect(pending).toBeInstanceOf(Promise)
    expect(await pending.catch((reason: unknown) => reason)).toBe(error)
    const iterator = rows('x')
    expect(iterator).not.toBeInstanceOf(Promise)
    await expect(iterator.next()).rejects.toBe(error)
  })

  it("shield - keeps the telefunction's own properties", async () => {
    // Like lodash's `memoize()`
    const cache = new Map<string, Promise<number>>()
    const byRegion = Symbol('byRegion')
    let price = 3
    const loadPrice = Object.assign(
      async (sku: string) => {
        const hit = loadPrice.cache.get(sku)
        if (hit) return hit
        const result = Promise.resolve(price)
        loadPrice.cache.set(sku, result)
        return result
      },
      { cache, [byRegion]: new Map<string, number>(), [inspect.custom]: () => '<price lookup>' },
    )
    const getPrice = shield([shield.type.string], loadPrice)
    expect(getPrice.cache).toBe(cache)
    expect(getPrice[byRegion]).toBe(loadPrice[byRegion])
    expect(inspect(getPrice)).toBe('<price lookup>')
    expect(await getPrice('SKU')).toBe(3)
    price = 4
    getPrice.cache = new Map()
    const direct = await getPrice('SKU')
    const response = await serve({
      url: '/_telefunc',
      method: 'POST',
      headers: { 'content-type': 'text/plain', 'x-telefunc-request': 'txt' },
      body: JSON.stringify({ file: '', name: 'getPrice', args: ['SKU'] }),
      telefunctions: { getPrice },
    })
    expect([direct, response.statusCode, await response.getBody()]).toEqual([4, 200, '{"ret":4}'])
    expect(getPrice.cache).toBe(loadPrice.cache)
    await expect(getPrice(1 as never)).rejects.toBeInstanceOf(ShieldValidationError)
  })

  it('forwards a non-enumerable own method and keeps the wrapper name and length', () => {
    const clearCache = vi.fn()
    const cached = Object.assign(
      async function loadPrice(sku: string) {
        return sku
      },
      { clearCache },
    )
    Object.defineProperty(cached, 'clearCache', { enumerable: false })
    const getPrice = shield([shield.type.string], cached)

    getPrice.clearCache()
    expect(clearCache).toHaveBeenCalledOnce()
    expect(Object.getOwnPropertyDescriptor(getPrice, 'clearCache')?.enumerable).toBe(false)
    expect(getPrice.name).toBe('loadPrice')
    expect(getPrice.length).toBe(1)
  })

  it('preserves the arity of a handler with built-in, Standard Schema and layered shields', () => {
    const t = shield.type
    async function loadPrice(currency: string, sku: string) {
      return `${currency} ${sku}`
    }
    const builtIn = shield([t.string, t.string], loadPrice)
    const standardSchema = shield(string, string, loadPrice)
    const layered = shield(string, string, builtIn)
    expect(builtIn.length).toBe(2)
    expect(standardSchema.length).toBe(2)
    expect(layered.length).toBe(2)
  })

  it('allows omitting only the interface fields accepted as undefined by the shield', async () => {
    const t = shield.type
    interface Filter {
      name: string
      ownerId: number | undefined
    }
    interface RequiredFilter {
      name: string
      ownerId: number | undefined
    }
    const optional = shield([{ name: t.string, ownerId: t.optional(t.number) }], async (filter: Filter) => filter)
    const required = shield([{ name: t.string, ownerId: t.number }], async (filter: RequiredFilter) => filter)
    expect(await optional({ name: 'Orders' })).toEqual({ name: 'Orders' })
    expect(await optional({ name: 'Orders', ownerId: undefined })).toEqual({ name: 'Orders', ownerId: undefined })
    expect(await required({ name: 'Orders', ownerId: 1 })).toEqual({ name: 'Orders', ownerId: 1 })
    // @ts-expect-error The shield requires ownerId
    await expect(required({ name: 'Orders' })).rejects.toBeInstanceOf(ShieldValidationError)

    const values = shield(
      [t.array(t.number), t.date, t.file, t.blob, t.nullable(t.number), t.or(t.number, t.string)],
      async (...args) => args,
    )
    expectTypeOf(values).parameters.toEqualTypeOf<[number[], Date, File, Blob, number | null, number | string]>()

    const personal = { kind: t.const('personal'), ownerId: t.optional(t.number) }
    const shared = { kind: t.const('shared'), ownerId: t.number }
    const list = shield(
      [t.or(personal, shared)],
      async (filter: { kind: 'personal'; ownerId?: number | undefined } | { kind: 'shared'; ownerId: number }) =>
        filter,
    )
    expect(await list({ kind: 'personal' })).toEqual({ kind: 'personal' })
    // @ts-expect-error Only the personal filter can omit ownerId
    await expect(list({ kind: 'shared' })).rejects.toBeInstanceOf(ShieldValidationError)
  })

  it('keeps interface fields required when the shield is a union', async () => {
    const t = shield.type
    interface Filter {
      kind: 'auto' | 'manual'
      limit: number | undefined
    }
    const filter = shield(
      [t.or({ kind: t.const('auto'), limit: t.optional(t.number) }, { kind: t.const('manual'), limit: t.number })],
      async (value: Filter) => value.limit ?? 12,
    )
    expect(await filter({ kind: 'auto', limit: undefined })).toBe(12)
    expect(await filter({ kind: 'manual', limit: 3 })).toBe(3)
    // @ts-expect-error The manual filter requires limit
    await expect(filter({ kind: 'manual' })).rejects.toBeInstanceOf(ShieldValidationError)
    if (1 !== 1) {
      const client = createClient<{ filter: typeof filter }>()
      client.filter({ kind: 'manual', limit: 3 })
      // @ts-expect-error The manual filter requires limit on the client too
      client.filter({ kind: 'manual' })
    }
  })

  it('uses a single built-in string schema for direct and RPC calls', async () => {
    const upper = shield(shield.type.string, async (text) => text.toUpperCase())
    expectTypeOf(upper).parameters.toEqualTypeOf<[string]>()
    expect(await upper('alpha')).toBe('ALPHA')
    await expect(upper(42 as never)).rejects.toBeInstanceOf(ShieldValidationError)

    function call(value: unknown) {
      return serve({
        url: '/_telefunc',
        method: 'POST',
        headers: { 'content-type': 'text/plain', 'x-telefunc-request': 'txt' },
        body: JSON.stringify({ file: '', name: 'upper', args: [value] }),
        telefunctions: { upper },
      })
    }
    const accepted = await call('alpha')
    expect(accepted.statusCode).toBe(200)
    expect(await accepted.getBody()).toBe('{"ret":"ALPHA"}')
    expect((await call(42)).statusCode).toBe(422)
  })

  it('validates files and blobs as standalone schemas', async () => {
    const t = shield.type
    const upload = shield(t.file, async (file) => {
      expectTypeOf(file).toEqualTypeOf<File>()
      return `${file.name}:${await file.text()}`
    })
    const read = shield(t.blob, async (blob) => {
      expectTypeOf(blob).toEqualTypeOf<Blob>()
      return blob.text()
    })
    const client = createClient<{ upload: typeof upload; read: typeof read }>()
    expectTypeOf(client.upload).parameters.toEqualTypeOf<[File]>()
    expectTypeOf(client.read).parameters.toEqualTypeOf<[Blob]>()

    const stream = () => new Blob(['alpha']).stream()
    const file = new LazyFile(5, 'text/plain', 'note.txt', 0, stream)
    const blob = new LazyBlob(5, 'text/plain', stream)
    expect(await upload(file)).toBe('note.txt:alpha')
    expect(await read(blob)).toBe('alpha')
    await expect(upload(blob as never)).rejects.toBeInstanceOf(ShieldValidationError)
    await expect(read('alpha' as never)).rejects.toBeInstanceOf(ShieldValidationError)
  })

  it('combines built-in schemas with other schemas and optional arguments', async () => {
    const t = shield.type
    const label = shield(string, t.file, async (title, file) => {
      expectTypeOf(title).toEqualTypeOf<string>()
      expectTypeOf(file).toEqualTypeOf<File>()
      return `${title}:${file.name}`
    })
    const summary = shield({ title: string, file: t.file, count: t.optional(t.number) }, async (entry) => {
      expectTypeOf(entry).toEqualTypeOf<{ title: string; file: File; count?: number | undefined }>()
      return `${entry.title}:${entry.file.name}:${entry.count ?? 1}`
    })
    const repeat = shield(t.string, t.optional(t.number), async (name, count) => {
      expectTypeOf(name).toEqualTypeOf<string>()
      expectTypeOf(count).toEqualTypeOf<number | undefined>()
      return name.repeat(count ?? 1)
    })
    expectTypeOf(repeat).parameters.toEqualTypeOf<[string, (number | undefined)?]>()
    const file = new File(['alpha'], 'note.txt')
    expect(await label('Notes', file)).toBe('Notes:note.txt')
    expect(await summary({ title: 'Notes', file })).toBe('Notes:note.txt:1')
    expect(await summary({ title: 'Notes', file, count: 2 })).toBe('Notes:note.txt:2')
    expect(await repeat('Notes')).toBe('Notes')
    await expect(label('Notes', 'note.txt' as never)).rejects.toBeInstanceOf(ShieldValidationError)
    await expect(summary({ title: 'Notes', file, count: '2' as never })).rejects.toBeInstanceOf(ShieldValidationError)
    await expect(repeat('Notes', '2' as never)).rejects.toBeInstanceOf(ShieldValidationError)
  })

  it('validates a built-in array as one argument', async () => {
    const t = shield.type
    const join = shield(t.array(t.string), async (values) => {
      expectTypeOf(values).toEqualTypeOf<string[]>()
      return values.join(',')
    })
    expect(await join(['A', 'B'])).toBe('A,B')
    await expect(join(['A', 2 as never])).rejects.toBeInstanceOf(ShieldValidationError)

    const address = { street: t.string, unit: t.optional(t.number) }
    const addresses = t.array(address)
    const route = shield(addresses, async (rows) => rows[0]?.street)
    const rows: shield.infer<typeof addresses> = [{ street: 'Main' }]
    expect(await route(rows)).toBe('Main')
    // @ts-expect-error The street is required
    await expect(route([{ unit: 1 }])).rejects.toBeInstanceOf(ShieldValidationError)
  })

  it('accepts one argument with the built-in any schema, even when the handler needs none', async () => {
    const t = shield.type
    const echo = shield(t.any, async (value) => {
      expectTypeOf(value).toBeAny()
      return value
    })
    const ack = shield(t.any, async () => 'ack')
    expect(await echo(42)).toBe(42)
    expect(await ack({ event: 'finished' })).toBe('ack')
  })

  it('validates a built-in tuple as one argument or field', async () => {
    const t = shield.type
    const pair = t.tuple(t.string, t.number)
    const schema: StandardSchemaV1<[string, number]> = pair
    const direct = shield(pair, async ([name, count]) => `${name}:${count}`)
    const typed = shield(schema, async ([name, count]) => `${name}:${count}`)
    const telefunctions = { direct, typed }

    for (const name of ['direct', 'typed'] as const) {
      const format = telefunctions[name]
      expect(await format(['A', 2])).toBe('A:2')
      // @ts-expect-error The tuple is one argument
      await expect(format('A', 2)).rejects.toBeInstanceOf(ShieldValidationError)

      function call(args: unknown[]) {
        return serve({
          url: '/_telefunc',
          method: 'POST',
          headers: { 'content-type': 'text/plain', 'x-telefunc-request': 'txt' },
          body: JSON.stringify({ file: '', name, args }),
          telefunctions,
        })
      }
      const accepted = await call([['A', 2]])
      expect([accepted.statusCode, await accepted.getBody()]).toEqual([200, '{"ret":"A:2"}'])
      expect((await call(['A', 2])).statusCode).toBe(422)
    }

    const inField = shield({ pair }, async ({ pair }) => {
      expectTypeOf(pair).toEqualTypeOf<[string, number]>()
      return pair.join(':')
    })
    expect(await inField({ pair: ['A', 2] })).toBe('A:2')
    await expect(inField({ pair: ['A', '2' as never] })).rejects.toBeInstanceOf(ShieldValidationError)
  })

  it('shield - wrong usage', () => {
    const telefunction = async (_text: string) => {}
    // @ts-expect-error The shield is missing its `[]`
    expect(() => shield(telefunction, shield.type.string)).toThrow(
      '[shield(telefunction, args)] `args` should be an array. Example of correct usage: `shield(telefunction, [shield.type.string])`.',
    )
    // @ts-expect-error Schemas go before the telefunction
    expect(() => shield(telefunction, string)).toThrow('Pass the schemas before the telefunction')
    // @ts-expect-error A string is no schema
    expect(() => shield('not-a-schema', telefunction)).toThrow('argument 0 should be a schema')
  })

  it("__applyShield() installs no generated shield on a telefunction that has the user's shield()", () => {
    const t = shield.type
    const typeShielded = shield([t.string], async (_text) => {})
    __applyShield(typeShielded, [t.number])
    expect(shieldApply(typeShielded, ['a'])).toBe(true)
    const schemaShielded = shield(string, async () => {})
    __applyShield(schemaShielded, [t.number])
    expect(schemaShielded).not.toHaveProperty('__telefunc_shield')
  })

  it('shield - human readable', () => {
    const t = shield.type
    expect(shieldToHumandReadable([t.string, t.number])).toBe('[string,number]')
    expect(shieldToHumandReadable([t.string, t.optional(t.number)])).toBe('[string,number|undefined]')
    expect(shieldToHumandReadable([{ a: t.string, b: t.nullable(t.number) }])).toBe('[{a:string,b:number|null}]')
    expect(shieldToHumandReadable(myTelefunctionShield)).toBe(
      '[{a:number},string|number|null|{b:number,arr:[number,undefined,1|true]},number[]|undefined]',
    )
  })

  it('shield - unit', () => {
    const t = shield.type

    {
      const telefunction = (...[]: any) => {}
      shield([t.string, t.optional(t.number)], telefunction)
      expect(shieldApply(telefunction, ['a', 1])).toBe(true)
      expect(shieldApply(telefunction, ['a', undefined])).toBe(true)
      expect(shieldApply(telefunction, ['a', undefined, undefined])).toBe(true)
      expect(shieldApply(telefunction, ['a'])).toBe(true)
      expect(shieldApply(telefunction, ['a', false])).toBe('[root] > [tuple: element 1] is of wrong type')
    }

    {
      const telefunction = (...[]: any) => {}
      shield([t.string, t.nullable(t.number)], telefunction)
      expect(shieldApply(telefunction, ['a', 1])).toBe(true)
      expect(shieldApply(telefunction, ['a', null])).toBe(true)
      expect(shieldApply(telefunction, ['a', null, undefined])).toBe(true)
      expect(shieldApply(telefunction, ['a', undefined])).toBe('[root] > [tuple: element 1] is of wrong type')
      expect(shieldApply(telefunction, ['a'])).toBe('[root] > [tuple: element 1] is of wrong type')
    }

    {
      const telefunction = (...[]: any) => {}
      shield([t.or(t.string, t.number)], telefunction)
      expect(shieldApply(telefunction, ['a'])).toBe(true)
      expect(shieldApply(telefunction, [1])).toBe(true)
      expect(shieldApply(telefunction, [1, 1])).toBe('[root] > [tuple: element 1] is `1` but should be `undefined`.')
    }

    {
      const telefunction = (...[]: [{ a: [string, number] }]) => {}
      shield([{ a: t.tuple(t.string, t.number) }], telefunction)
      expect(shieldApply(telefunction, [{ a: ['', 0] }])).toBe(true)
      expect(shieldApply(telefunction, [{}])).toBe(
        '[root] > [tuple: element 0] > [object: value of key `a`] is `undefined` but should be `tuple`.',
      )
    }

    {
      const telefunction = shield([t.object(t.number)], (_a) => {})
      expect(shieldApply(telefunction, [{ k: 'some string' }])).toBe(
        '[root] > [tuple: element 0] > [object: value of key `k`] is `string` but should be `number`.',
      )
    }
    {
      const telefunction = shield([{ a: { b: { c: t.const(42) } } }], (_a) => {})
      expect(shieldApply(telefunction, [{ a: { b: { c: 'some string' } } }])).toBe(
        '[root] > [tuple: element 0] > [object: value of key `a`] > [object: value of key `b`] > [object: value of key `c`] is `some string` but should be `42`.',
      )
    }
    {
      const telefunction = shield([{ a: { b: { c: t.const(42) } } }], (_a) => {})
      expect(shieldApply(telefunction, [{ a: { b: { d: 42 } } }])).toBe(
        '[root] > [tuple: element 0] > [object: value of key `a`] > [object: value of key `b`] > [object: value of key `c`] is `undefined` but should be `42`.',
      )
    }
    {
      const telefunction = shield([{ a: { b: { c: t.const(42) } } }], (_a) => {})
      expect(shieldApply(telefunction, [{ a: { b: { c: 42, d: 42 } } }])).toBe(
        '[root] > [tuple: element 0] > [object: value of key `a`] > [object: value of key `b`] > [object: value of key `d`] is `42` but should be `undefined`.',
      )
    }
  })

  const t = shield.type
  const myTelefunctionShield = t.tuple(
    { a: t.number },
    t.or(t.string, t.number, t.const(null), {
      b: t.number,
      arr: t.tuple(t.number, t.const(undefined), t.or(t.const(1), t.const(true))),
    }),
    t.optional(t.array(t.number)),
  )
  it('shield - full', () => {
    shield(myTelefunction, myTelefunctionShield)
    function myTelefunction(...[]: any) {}
    expect(shieldApply(myTelefunction, [{ a: 1 }, 'b', [22, 33]])).toBe(true)
    expect(shieldApply(myTelefunction, [{ a: 0 }, null, []])).toBe(true)
    expect(shieldApply(myTelefunction, [{ a: -Infinity }, { b: 42, arr: [1, undefined, true] }, [22, 33, 44]])).toBe(
      true,
    )
    expect(shieldApply(myTelefunction, [{ a: 0 }, ''])).toBe(true)
    expect(shieldApply(myTelefunction, [{ a: '' }])).toBe(
      '[root] > [tuple: element 0] > [object: value of key `a`] is `string` but should be `number`.',
    )
    expect(shieldApply(myTelefunction, [{ a: 0 }])).toBe('[root] > [tuple: element 1] is of wrong type')
    expect(shieldApply(myTelefunction, [])).toBe('[root] > [tuple: element 0] is `undefined` but should be `object`.')
  })

  function testTypescriptBasics() {
    shield(onNewTodoItem, [shield.type.string])
    function onNewTodoItem(_text: string) {}
  }

  function testTypescriptFull() {
    shield(myTelefunction, myTelefunctionShield)

    function myTelefunction(
      _a: { a: number },
      _b: string | number | null | { b: number; arr: [number, undefined, 1 | true] },
      _c: number[] | undefined,
    ) {}

    shield(myTelefunctionInferred, myTelefunctionShield)
    function myTelefunctionInferred(...args: shield.infer<typeof myTelefunctionShield>) {
      expectTypeOf(args).toEqualTypeOf<Parameters<typeof myTelefunction>>()
    }
  }

  function testTypescriptInferred() {
    const t = shield.type
    const uploadShield = { title: string, file: t.file, count: t.optional(t.number) }
    expectTypeOf<shield.infer<typeof uploadShield>>().toEqualTypeOf<{
      title: string
      file: File
      count?: number | undefined
    }>()
    expectTypeOf<shield.infer<{ text: typeof t.string }>>().toEqualTypeOf<{ text: string }>()
    expectTypeOf<shield.infer<typeof t.file>>().toEqualTypeOf<File>()
    expectTypeOf<shield.infer<typeof t.blob>>().toEqualTypeOf<Blob>()
    expectTypeOf<shield.infer<typeof priority>>().toEqualTypeOf<'low' | 'high'>()

    type Order = { sku: string; note: string | undefined }
    const save = shield([t.any], async (order: Order) => order.sku)
    expectTypeOf(save).parameters.toEqualTypeOf<[order: Order]>()
    // @ts-expect-error The handler still requires an Order
    save(42)
    // @ts-expect-error The built-in any shield preserves the handler's required fields
    save({ sku: 'A' })

    type Product = { sku: string | undefined }
    const load = shield([{ sku: t.string }], async (item: Product) => item.sku ?? 'default')
    load({ sku: 'A' })
    // @ts-expect-error The shield requires sku
    load({})

    shield([t.string, t.optional(t.number)], async (text, times) => {
      expectTypeOf(text).toEqualTypeOf<string>()
      expectTypeOf(times).toEqualTypeOf<number | undefined>()
    })
    const order = async (sku: string, quantity: number) => `${quantity} ${sku}`
    type Args = Parameters<typeof order>
    expectTypeOf(shield<Args, Args, typeof order>(order, [t.string, t.number])).toEqualTypeOf<typeof order>()
    // @ts-expect-error The shield doesn't match the telefunction's arguments
    shield([t.number], async (_text: string) => {})
    // @ts-expect-error The telefunction accepts fewer values than its shield
    shield([t.or(t.string, t.number)], async (_text: string) => {})
    const onNewMilestone = shield(
      [{ name: t.string, deadline: t.nullable(t.date), ownerId: t.optional(t.number) }],
      async ({ ownerId }) => {
        expectTypeOf(ownerId).toEqualTypeOf<number | undefined>()
      },
    )
    onNewMilestone({ name: 'Release', deadline: null })
    createClient<{ onNewMilestone: typeof onNewMilestone }>().onNewMilestone({ name: 'Release', deadline: null })
    type Milestone = { name: string; ownerId: number | undefined }
    shield([{ name: t.string, ownerId: t.optional(t.number) }], async (milestone: Milestone) => milestone)

    const holder = {
      prefix: 'lang:',
      show: shield(
        [{ locale: t.string, precision: t.optional(t.number) }],
        async function (this: { prefix: string }, { locale }: { locale: string; precision: number | undefined }) {
          return this.prefix + locale
        },
      ),
    }
    holder.show({ locale: 'en' })
    const show = holder.show
    // @ts-expect-error Omitting an optional field still requires the receiver
    show({ locale: 'en' })
  }

  function testTypescriptOverloads() {
    const t = shield.type
    // @ts-expect-error An array schema expects one array argument
    shield(t.array(t.string), async (name: string) => name.toUpperCase())
    // @ts-expect-error An array schema doesn't validate positional strings
    shield(t.array(t.string), async (...names: string[]) => names.join(','))
    // @ts-expect-error A standalone array schema can't use the synchronous legacy overload
    shield(t.array(t.string), () => 'ack')
    // @ts-expect-error There is only one schema
    shield(t.any, async (a: string, b: number) => a + b)
    // @ts-expect-error A schema-first handler must return a promise or async generator
    const stream: ReadableStream = shield(t.any, () => new ReadableStream())()
    expectTypeOf(stream).toEqualTypeOf<ReadableStream>()
    // @ts-expect-error A tuple schema expects a single tuple argument
    shield(t.tuple(t.string, t.number), async (a: string, b: number) => a + b)

    const handler = async (value: null) => value
    type Args = Parameters<typeof handler>
    shield<Args, Args, typeof handler>([t.const(null)], handler)
    shield<Args, Args, typeof handler>(handler, [t.const(null)])

    const undefinedHandler = async (value: undefined) => value
    type UndefinedArgs = Parameters<typeof undefinedHandler>
    shield<UndefinedArgs, UndefinedArgs, typeof undefinedHandler>([t.const(undefined)], undefinedHandler)
    shield<UndefinedArgs, UndefinedArgs, typeof undefinedHandler>(undefinedHandler, [t.const(undefined)])

    const anyHandler = async (value: any) => value
    type AnyArgs = Parameters<typeof anyHandler>
    shield<AnyArgs, AnyArgs, typeof anyHandler>([t.any], anyHandler)
    shield<AnyArgs, AnyArgs, typeof anyHandler>(anyHandler, [t.any])

    const orderHandler = async (value: { sku: string }) => value.sku
    type OrderArgs = Parameters<typeof orderHandler>
    shield<OrderArgs, OrderArgs, typeof orderHandler>([t.any], orderHandler)
    shield<OrderArgs, OrderArgs, typeof orderHandler>(orderHandler, [t.any])
    // @ts-expect-error A number schema can't validate an order
    shield<OrderArgs, OrderArgs, typeof orderHandler>([t.number], orderHandler)

    const nullOnly = shield([t.const(null)], async (value) => {
      expectTypeOf(value).toEqualTypeOf<null>()
    })
    expectTypeOf(nullOnly).parameters.toEqualTypeOf<[null]>()
    const add = shield([{ text: t.string, done: t.optional(t.boolean) }], async (todo) => {
      expectTypeOf(todo.done).toEqualTypeOf<boolean | undefined>()
      todo.text = todo.text.trim()
    })
    add({ text: 'Read' })
  }

  // Let TS believe that `testTypescript*` are not dangling
  if (1 !== 1) {
    testTypescriptBasics()
    testTypescriptFull()
    testTypescriptInferred()
    testTypescriptOverloads()
  }
})
