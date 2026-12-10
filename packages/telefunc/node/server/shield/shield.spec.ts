import { shield, shieldApply, shieldToHumandReadable, __applyShield } from '../shield.js'
import { serve } from '../telefunc.js'
import { delayedString, priority, string } from './schemas.fixture.js'
import { ShieldValidationError } from '../../../shared/ShieldValidationError.js'
import { getContext, provideTelefuncContext } from '../context/getContext.js'
import { expect, expectTypeOf, describe, it, vi } from 'vitest'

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

  it('passes next(), throw() and return() of a server call through to the async generator', async () => {
    const t = shield.type
    const user = () => getContext<{ user: string }>().user
    async function* telefunction(cursor: string): AsyncGenerator<unknown, string | void, unknown> {
      try {
        const sent = yield `${cursor} ${user()}`
        yield sent
        yield user()
      } catch (err) {
        yield (err as Error).message
      } finally {
        yield 'cleanup'
      }
    }
    const firstPull = (generator: AsyncGenerator<unknown>) =>
      provideTelefuncContext({ user: 'Alice' }, () => generator.next())

    for (const rows of [shield([t.string], telefunction), shield(delayedString, telefunction)]) {
      const sent = rows('cursor-1')
      expect(await firstPull(sent)).toEqual({ value: 'cursor-1 Alice', done: false })
      expect(await sent.next('cursor-2')).toEqual({ value: 'cursor-2', done: false })
      // The context of the first pull doesn't leak into later pulls
      expect((await sent.next()).value).toContain('[getContext()] Make sure to call provideTelefuncContext()')

      const thrown = rows('cursor-1')
      await firstPull(thrown)
      expect(await thrown.throw(new Error('stop'))).toEqual({ value: 'stop', done: false })

      const returned = rows('cursor-1')
      await firstPull(returned)
      expect(await returned.return('early')).toEqual({ value: 'cleanup', done: false })
      expect(await returned.next()).toEqual({ value: 'early', done: true })
    }
  })

  it('returns the async generator of a function that returns one, and a promise of any other result', async () => {
    const t = shield.type
    async function* rows(prefix: string) {
      yield prefix
      yield `${prefix}2`
    }
    const list = shield([t.string], (prefix) => rows(prefix))
    expect(await list('A').next()).toEqual({ value: 'A', done: false })
    const all: string[] = []
    for await (const row of list('A')) all.push(row)
    expect(all).toEqual(['A', 'A2'])
    await expect(list(42 as never)).rejects.toBeInstanceOf(ShieldValidationError)
    const listOfUser = shield([t.string], (prefix) => rows(`${prefix} ${getContext<{ user: string }>().user}`))
    const generator = provideTelefuncContext({ user: 'Alice' }, () => listOfUser('A'))
    expect(await generator.next()).toEqual({ value: 'A Alice', done: false })

    const trim = shield([t.string], (text) => text.trim())
    const trimmed = trim(' ok ')
    expect(trimmed).toBeInstanceOf(Promise)
    expect(await trimmed).toBe('ok')
    const fail = shield([t.string], (text): string => {
      throw new Error(`Failed ${text}`)
    })
    const failed = fail('a')
    expect(failed).toBeInstanceOf(Promise)
    await expect(failed).rejects.toThrow('Failed a')
  })

  it('refuses a second shield() on a telefunction', () => {
    const t = shield.type
    const upper = shield(string, async (text) => text.toUpperCase())
    expect(() => shield(string, upper)).toThrow('The telefunction already has a shield()')
    expect(() => shield([t.string], upper)).toThrow('The telefunction already has a shield()')
    expect(() => shield(upper, [t.string])).toThrow('The telefunction already has a shield()')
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
        body: JSON.stringify({ name: 'upper', args: [value] }),
        telefunctions: { upper },
      })
    }
    const accepted = await call('alpha')
    expect(accepted.statusCode).toBe(200)
    expect(await accepted.getBody()).toBe('{"ret":"ALPHA"}')
    expect((await call(42)).statusCode).toBe(422)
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
    expectTypeOf<shield.infer<typeof t.file>>().toEqualTypeOf<File>()
    expectTypeOf<shield.infer<typeof priority>>().toEqualTypeOf<'low' | 'high'>()
    shield([t.string, t.optional(t.number)], async (text, times) => {
      expectTypeOf(text).toEqualTypeOf<string>()
      expectTypeOf(times).toEqualTypeOf<number | undefined>()
    })
    const rows = t.array({ title: t.string, note: t.optional(t.string) })
    type Rows = { title: string; note?: string | undefined }[]
    expectTypeOf<shield.infer<typeof rows>>().toEqualTypeOf<Rows>()
    expectTypeOf(shield(rows, async (rows) => rows)).parameters.toEqualTypeOf<[Rows]>()
    shield(
      [{ name: t.string, ownerId: t.optional(t.number) }],
      async (_owner: { name: string; ownerId: number | undefined }) => {},
    )
    const todo = t.tuple({ label: t.string, note: t.optional(t.string) })
    const todoLabel = shield(todo, async ([row]) => row.label)
    expectTypeOf(todoLabel([{ label: 'Todo' }])).toEqualTypeOf<Promise<string>>()
    shield(async (_todo: { label: string; note: string | undefined }) => {}, todo)
    const change = t.tuple(t.string, { label: t.string, note: t.optional(t.string) })
    const update = async ([id, row]: [string, { label: string; note: string | undefined }]) => id + row.label
    shield([change], update)
    shield(update, [change])
    shield(update, t.tuple(change))
    const titles = t.tuple({ title: t.string, note: t.optional(t.string) })
    const firstTitle = async (rows: [{ title: string; note: string | undefined }]) => rows[0].title
    shield([titles], firstTitle)
    shield(firstTitle, [titles])
    shield(firstTitle, t.tuple(titles))
  }

  function testTypescriptOverloads() {
    const t = shield.type
    const order = async (sku: string, quantity: number) => `${quantity} ${sku}`
    type Args = Parameters<typeof order>
    expectTypeOf(shield<Args, Args, typeof order>([t.string, t.number], order)).toEqualTypeOf<typeof order>()
    expectTypeOf(shield<Args, Args, typeof order>(order, [t.string, t.number])).toEqualTypeOf<typeof order>()
    const upper = async (label: string) => label.toUpperCase()
    type UpperArgs = Parameters<typeof upper>
    expectTypeOf(shield<UpperArgs, UpperArgs, typeof upper>([t.any], upper)).toEqualTypeOf<typeof upper>()
    // @ts-expect-error `null` isn't a `string`
    shield<UpperArgs, UpperArgs, typeof upper>([t.nullable(t.string)], upper)
    // @ts-expect-error `undefined` isn't a `string`
    shield<UpperArgs, UpperArgs, typeof upper>(upper, [t.optional(t.string)])
    const normalize = async (label: string | null) => label?.toUpperCase()
    type NormalizeArgs = Parameters<typeof normalize>
    const validators: NormalizeArgs = [t.nullable(t.string)]
    shield<NormalizeArgs, NormalizeArgs, typeof normalize>(validators, normalize)
    shield(validators, normalize)
    shield(normalize, validators)
    const reserved = async (_unused: undefined, label: string) => label
    shield([undefined, t.string], reserved)
    shield(reserved, [undefined, t.string])

    const settings = { language: 'en', pageSize: 10 }
    const getSetting = shield(
      [t.or(t.const('language'), t.const('pageSize'))],
      async <K extends keyof typeof settings>(key: K) => settings[key],
    )
    expectTypeOf(getSetting('pageSize')).toEqualTypeOf<Promise<number>>()
    function read(key: 'title'): Promise<string>
    function read(key: 'count'): Promise<number>
    function read(key: 'title' | 'count'): Promise<string | number>
    async function read(key: 'title' | 'count'): Promise<string | number> {
      return key === 'title' ? 'Title' : 1
    }
    const readShielded = shield([t.or(t.const('title'), t.const('count'))], read)
    expectTypeOf(readShielded('title')).toEqualTypeOf<Promise<string>>()
    expectTypeOf(readShielded('count')).toEqualTypeOf<Promise<number>>()
    const greet = shield([t.string], async function (this: { prefix: string }, name: string) {
      return `${this.prefix} ${name}`
    })
    expectTypeOf(greet).thisParameter.toEqualTypeOf<{ prefix: string }>()
    // @ts-expect-error The telefunction needs its `this`
    greet('Alice')
    const lookup = Object.assign(async (sku: string) => sku, { cache: new Map<string, string>() })
    // @ts-expect-error The telefunction that shield() returns has no `cache`
    shield([t.string], lookup).cache
    const label = shield([t.string], function (this: { prefix: string }, text: string) {
      return `${this.prefix} ${text}`
    })
    expectTypeOf(label).returns.toEqualTypeOf<Promise<string>>()
    expectTypeOf(label).thisParameter.toEqualTypeOf<{ prefix: string }>()
    type Subprocess = Promise<string> & { kill(): void }
    const run = shield([t.string], (arg: string): Subprocess => Object.assign(Promise.resolve(arg), { kill() {} }))
    expectTypeOf(run).returns.toEqualTypeOf<Promise<string>>()
    // @ts-expect-error The telefunction that shield() returns doesn't return the subprocess
    run('--version').kill
    // @ts-expect-error The shield doesn't match the telefunction's arguments
    shield([t.number], async (_text: string) => {})
    // @ts-expect-error There is only one schema
    shield(t.any, async (a: string, b: number) => a + b)
  }

  // Let TS believe that `testTypescript*` are not dangling
  if (1 !== 1) {
    testTypescriptBasics()
    testTypescriptFull()
    testTypescriptInferred()
    testTypescriptOverloads()
  }
})
