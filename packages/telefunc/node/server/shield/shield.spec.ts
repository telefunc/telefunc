import { __applyShield, shield, shieldApply, shieldToHumandReadable } from '../shield.js'
import type { StandardSchemaV1 } from './standardSchema.js'
import { ShieldValidationError } from '../../../shared/ShieldValidationError.js'
import { getContext, provideTelefuncContext } from '../context/getContext.js'
import { expect, expectTypeOf, describe, it, onTestFinished, vi } from 'vitest'

// A Standard Schema V1, as Zod, Valibot or ArkType make one
const schema = <Input, Output = Input>(
  validate: StandardSchemaV1.Props<Input, Output>['validate'],
): StandardSchemaV1<Input, Output> => ({ '~standard': { version: 1, vendor: 'test', validate } })
const string = schema<string>((value) =>
  typeof value === 'string' ? { value } : { issues: [{ message: 'Expected a string' }] },
)
// Like `z.string().trim()`
const trimmed = schema<string>((value) =>
  typeof value === 'string' ? { value: value.trim() } : { issues: [{ message: 'Expected a string' }] },
)
// Like `z.enum(['low', 'high']).default('low')`
const priority = schema<'low' | 'high' | undefined, 'low' | 'high'>((value) =>
  value === undefined
    ? { value: 'low' }
    : value === 'low' || value === 'high'
      ? { value }
      : { issues: [{ message: 'Expected low or high' }] },
)

describe('shield', () => {
  it('shield - basic', () => {
    __applyShield(onNewTodoItem, [shield.type.string])
    function onNewTodoItem(_text: string) {}
    expect(shieldApply(onNewTodoItem, ['a'])).toBe(true)
    expect(shieldApply(onNewTodoItem, [1])).toBe('[root] > [tuple: element 0] is `number` but should be `string`.')
    expect(shieldApply(onNewTodoItem, [])).toBe('[root] > [tuple: element 0] is `undefined` but should be `string`.')
  })

  it('shield - shield.type', async () => {
    const t = shield.type
    const onNewTodo = shield(t.string, t.optional(t.number), async (text, priority) => [text, priority])
    expect(await onNewTodo('a')).toStrictEqual(['a', undefined])
    expect(await onNewTodo('a', 1)).toStrictEqual(['a', 1])
    await expect(onNewTodo(1 as never)).rejects.toThrow('0: [root] is `number` but should be `string`.')
    await expect(onNewTodo('a', false as never)).rejects.toThrow('1: [root] is of wrong type')

    const onPair = shield(t.tuple(t.string, t.number), async (pair) => pair)
    expect(await onPair(['a', 1])).toStrictEqual(['a', 1])
    // @ts-expect-error The tuple is one argument
    await expect(onPair('a', 1)).rejects.toThrow('Expected at most 1 argument, got 2')

    expect(() => t.array(string as never)).toThrow('[shield.type.array()]')
    expect(() => t.optional({ title: string } as never)).toThrow('[shield.type.optional()]')
    // @ts-expect-error A `{ field: validator }` object has only string keys
    expect(() => t.array({ [Symbol('key')]: t.string })).toThrow('symbol key')

    // A declared field that a record lacks is `undefined`, not the inherited `Object.prototype.constructor`
    const input = JSON.parse('{}')
    const constructorType = shield(
      t.optional({ constructor: t.optional(t.string) }),
      async (x) => typeof x?.constructor,
    )
    expect(await constructorType(input)).toBe('undefined')
    expect(Object.hasOwn(input, 'constructor')).toBe(false)
    const constructorTypes = shield(t.array({ constructor: t.optional(t.string) }), async (xs) =>
      xs.map((x) => typeof x.constructor),
    )
    expect(await constructorTypes(JSON.parse('[{}, { "constructor": "a" }]'))).toEqual(['undefined', 'string'])

    // Fields the shield doesn't declare are dropped, at any depth
    const S = { name: t.string }
    const cases = [
      [S, { name: 'a', extra: 1 }, { name: 'a' }],
      [t.optional(S), { name: 'a', toString: 'x' }, { name: 'a' }],
      [t.nullable(S), { name: 'a', extra: 1 }, { name: 'a' }],
      [t.array(S), [{ name: 'a', extra: 1 }], [{ name: 'a' }]],
      [t.or(S, t.number), { name: 'a', extra: 1 }, { name: 'a' }],
      [t.tuple(S), [{ name: 'a', extra: 1 }], [{ name: 'a' }]],
      [t.object(S), { k: { name: 'a', extra: 1 } }, { k: { name: 'a' } }],
    ] as const
    for (const [shieldArg, input, parsed] of cases) {
      const inputCopy = structuredClone(input)
      expect(await shield(shieldArg, async (x) => x)(input as never)).toStrictEqual(parsed)
      expect(input).toStrictEqual(inputCopy)
    }
    const record = shield(t.object(S), async (x) => x.constructor)
    expect(await record({ constructor: { name: 'a', extra: 1 } } as never)).toStrictEqual({ name: 'a' })
    const numbers = shield(t.object(t.number), async (x) => x)
    await expect(numbers({ k: 'some string' } as never)).rejects.toThrow(
      '0: [root] > [object: value of a key] is `string` but should be `number`.',
    )
    // A union takes the first branch that keeps every field, else the first that accepts the input
    const contact = shield(t.or({ email: t.optional(t.string) }, { phone: t.string }), async (x) => x)
    expect(await contact({ phone: '123' })).toStrictEqual({ phone: '123' })
    const update = shield(t.or({ id: t.number }, { id: t.number, title: t.string }), async (x) => x)
    expect(await update({ id: 1, title: 'x' })).toStrictEqual({ id: 1, title: 'x' })
    expect(await update({ id: 1, title: 'x', extra: 1 } as never)).toStrictEqual({ id: 1 })
  })

  it('shield - Standard Schema', async () => {
    const addTodo = shield({ title: trimmed, priority }, async (todo) => todo)
    // Parsed values, and only the declared fields
    expect(await addTodo({ title: '  hi  ', admin: true } as never)).toStrictEqual({ title: 'hi', priority: 'low' })
    await expect(addTodo({ title: 5 } as never)).rejects.toThrow('0.title: Expected a string')

    const asyncReject = schema<string>(async () => {
      throw new Error('Async')
    })
    const syncThrow = schema<string>(() => {
      throw new Error('Sync')
    })
    await expect(shield(asyncReject, syncThrow, async () => {})('a', 'b')).rejects.toThrow('Sync')

    const t = shield.type
    const special = shield(
      { ['__proto__']: string, constructor: t.optional(t.string), note: t.optional(t.string) },
      async (value) => value,
    )
    const parsed = await special(JSON.parse('{"__proto__":"a"}'))
    expect(Object.keys(parsed)).toEqual(['__proto__', 'constructor'])
    expect(Object.getPrototypeOf(parsed)).toBe(Object.prototype)
    expect([parsed.__proto__, parsed.constructor]).toEqual(['a', undefined])
    expect(() => shield({ [Symbol('key')]: string } as never, async () => {})).toThrow('symbol key')
  })

  it('shield - async generator', async () => {
    // Like `z.string().transform(async (s) => s.length)`
    const length = schema<string, number>(async (value) =>
      typeof value === 'string' ? { value: value.length } : { issues: [{ message: 'Expected a string' }] },
    )
    let ended = false
    // What TypeScript compiles `async function*` to for ES2017: a function that returns an async generator
    const count = shield(length, (n) =>
      (async function* () {
        try {
          for (let i = 0; i < n; i++) yield i
        } finally {
          ended = true
        }
      })(),
    )
    const ticks: number[] = []
    for await (const tick of count('abc')) ticks.push(tick)
    expect(ticks).toEqual([0, 1, 2])
    const counting = count('abcd')
    expect(await counting.next()).toEqual({ value: 0, done: false })
    ended = false
    expect(await counting.return(undefined)).toEqual({ value: undefined, done: true })
    expect(ended).toBe(true)
    // Each pull reads the context of the call, also once the caller is in another one
    const users = shield(length, async function* () {
      yield getContext<{ user: string }>().user
      yield getContext<{ user: string }>().user
    })
    const reading = provideTelefuncContext({ user: 'inner' }, () => users('a'))
    const read: string[] = []
    await provideTelefuncContext({ user: 'outer' }, async () => {
      for await (const user of reading) read.push(user)
    })
    expect(read).toEqual(['inner', 'inner'])
    await expect(count(1 as never)).rejects.toThrow(ShieldValidationError)
    await expect(count(1 as never).next()).rejects.toThrow(ShieldValidationError)
    const syncCount = shield(shield.type.number, (n) =>
      (async function* () {
        yield n
      })(),
    )
    await expect(syncCount('a' as never).next()).rejects.toThrow(ShieldValidationError)
    expect(await shield(length, async (n) => n)('ab')).toBe(2)

    // The value it returns, and the value sent to `.next()`
    const answer = shield(length, async function* (n): AsyncGenerator<number, string, number> {
      const sent = yield n
      return `answer ${sent}`
    })
    const answerCompiled = shield(length, (n) =>
      (async function* (): AsyncGenerator<number, string, number> {
        const sent = yield n
        return `answer ${sent}`
      })(),
    )
    for (const answering of [answer('word'), answerCompiled('word')]) {
      expect(await answering.next()).toEqual({ value: 4, done: false })
      expect(await answering.next(7)).toEqual({ value: 'answer 7', done: true })
    }
    await expect(answer(1 as never).next()).rejects.toThrow(ShieldValidationError)

    // A later throw or return cannot overtake the first read
    const throwCatch = shield(length, async function* (n) {
      try {
        yield n
      } catch {
        yield -1
      }
    })
    const tc = throwCatch('ab')
    const tcFirst = tc.next()
    const tcThrow = tc.throw(new Error('fail'))
    expect(await tcFirst).toEqual({ value: 2, done: false })
    expect(await tcThrow).toEqual({ value: -1, done: false })
    const sr = count('ab')
    await new Promise((resolve) => setImmediate(resolve))
    const srFirst = sr.next()
    const srReturn = sr.return('stop' as never)
    expect(await srFirst).toEqual({ value: 0, done: false })
    expect(await srReturn).toEqual({ value: 'stop', done: true })

    // A generator factory that throws, or an invalid call, fails the first pull, also a later one, and nothing else
    const unhandled: unknown[] = []
    const onUnhandled = (reason: unknown) => unhandled.push(reason)
    process.on('unhandledRejection', onUnhandled)
    onTestFinished(() => void process.off('unhandledRejection', onUnhandled))
    const factory = shield(shield.type.string, (s): AsyncGenerator<number> => {
      if (s === 'bad') throw new Error('bad')
      return (async function* () {
        yield s.length
      })()
    })
    const [failed, invalid] = [factory('bad'), count(1 as never)]
    await new Promise((resolve) => setImmediate(resolve))
    await expect(failed.next()).rejects.toThrow('bad')
    await expect(invalid.next()).rejects.toThrow(ShieldValidationError)
    await new Promise((resolve) => setImmediate(resolve))
    expect(unhandled).toEqual([])
  })

  it('shield - human readable', () => {
    const t = shield.type
    expect(shieldToHumandReadable([t.string, t.number])).toBe('[string,number]')
    expect(shieldToHumandReadable([t.string, t.optional(t.number)])).toBe('[string,number|undefined]')
    expect(shieldToHumandReadable([{ a: t.string, b: t.nullable(t.number) }])).toBe('[{a:string,b:number|null}]')
    expect(shieldToHumandReadable([...myTelefunctionShield])).toBe(
      '[{a:number},string|number|null|{b:number,arr:[number,undefined,1|true]},number[]|undefined]',
    )
  })

  it('shield - unit', () => {
    const t = shield.type

    {
      const telefunction = (...[]: any) => {}
      __applyShield(telefunction, [t.string, t.optional(t.number)])
      expect(shieldApply(telefunction, ['a', 1])).toBe(true)
      expect(shieldApply(telefunction, ['a', undefined])).toBe(true)
      expect(shieldApply(telefunction, ['a', undefined, undefined])).toBe(true)
      expect(shieldApply(telefunction, ['a'])).toBe(true)
      expect(shieldApply(telefunction, ['a', false])).toBe('[root] > [tuple: element 1] is of wrong type')
    }

    {
      const telefunction = (...[]: any) => {}
      __applyShield(telefunction, [t.string, t.nullable(t.number)])
      expect(shieldApply(telefunction, ['a', 1])).toBe(true)
      expect(shieldApply(telefunction, ['a', null])).toBe(true)
      expect(shieldApply(telefunction, ['a', null, undefined])).toBe(true)
      expect(shieldApply(telefunction, ['a', undefined])).toBe('[root] > [tuple: element 1] is of wrong type')
      expect(shieldApply(telefunction, ['a'])).toBe('[root] > [tuple: element 1] is of wrong type')
    }

    {
      const telefunction = (...[]: any) => {}
      __applyShield(telefunction, [t.or(t.string, t.number)])
      expect(shieldApply(telefunction, ['a'])).toBe(true)
      expect(shieldApply(telefunction, [1])).toBe(true)
      expect(shieldApply(telefunction, [1, 1])).toBe(
        '[root] > [tuple: element 1] is `number` but should be `undefined`.',
      )
    }

    {
      const telefunction = (...[]: [{ a: [string, number] }]) => {}
      __applyShield(telefunction, [{ a: t.tuple(t.string, t.number) }])
      expect(shieldApply(telefunction, [{ a: ['', 0] }])).toBe(true)
      expect(shieldApply(telefunction, [{}])).toBe(
        '[root] > [tuple: element 0] > [object: value of key `a`] is `undefined` but should be `tuple`.',
      )
    }

    {
      const telefunction = (_a: unknown) => {}
      __applyShield(telefunction, [t.object(t.number)])
      expect(shieldApply(telefunction, [{ k: 'some string' }])).toBe(
        '[root] > [tuple: element 0] > [object: value of a key] is `string` but should be `number`.',
      )
      expect(shieldApply(telefunction, [{ constructor: 1 }])).toBe(true)
      expect(shieldApply(telefunction, [Object.assign(Object.create(null), { k: 1 })])).toBe(true)
    }
    {
      const telefunction = (_a: unknown) => {}
      __applyShield(telefunction, [{ a: { b: { c: t.const(42) } } }])
      expect(shieldApply(telefunction, [{ a: { b: { c: 'some string' } } }])).toBe(
        '[root] > [tuple: element 0] > [object: value of key `a`] > [object: value of key `b`] > [object: value of key `c`] is `string` but should be `42`.',
      )
    }
    {
      const telefunction = (_a: unknown) => {}
      __applyShield(telefunction, [{ a: { b: { c: t.const(42) } } }])
      expect(shieldApply(telefunction, [{ a: { b: { d: 42 } } }])).toBe(
        '[root] > [tuple: element 0] > [object: value of key `a`] > [object: value of key `b`] > [object: value of key `c`] is `undefined` but should be `42`.',
      )
    }
    {
      const telefunction = (_a: unknown) => {}
      __applyShield(telefunction, [{ a: { b: { c: t.const(42) } } }])
      expect(shieldApply(telefunction, [{ a: { b: { c: 42, d: 42 } } }])).toBe(
        '[root] > [tuple: element 0] > [object: value of key `a`] > [object: value of key `b`] > [object: value of a key] is `number` but should be `undefined`.',
      )
      expect(shieldApply(telefunction, [{ a: { b: { c: 42, d: undefined } } }])).toBe(
        '[root] > [tuple: element 0] > [object: value of key `a`] > [object: value of key `b`] > [object: value of a key] is `undefined` but should be missing.',
      )
    }
    {
      const telefunction = (_a: unknown) => {}
      __applyShield(telefunction, [t.optional(t.array({ name: t.string }))])
      expect(shieldApply(telefunction, [[{ name: 'a', extra: 1 }]])).toBe(
        '[root] > [tuple: element 0] is of wrong type',
      )
    }
    {
      const telefunction = (_a: unknown) => {}
      __applyShield(telefunction, [{ required: t.string }])
      expect(shieldApply(telefunction, [{ required: 'ready', toString: 'label' }])).toBe(
        '[root] > [tuple: element 0] > [object: value of a key] is `string` but should be `undefined`.',
      )
    }
    {
      const telefunction = (_a: unknown) => {}
      __applyShield(telefunction, [{ toString: t.optional(t.string) }])
      expect(shieldApply(telefunction, [{}])).toBe(true)
    }
    {
      const telefunction = (_a: unknown) => {}
      __applyShield(telefunction, [{ a: t.string }])
      expect(shieldApply(telefunction, [{ a: 'x', constructor: null }])).toBe(
        '[root] > [tuple: element 0] > [object: value of a key] is `null` but should be `undefined`.',
      )
      expect(shieldApply(telefunction, [{ a: 'x', constructor: 'y' }])).toBe(
        '[root] > [tuple: element 0] > [object: value of a key] is `string` but should be `undefined`.',
      )
      expect(shieldApply(telefunction, [Object.assign(Object.create(null), { a: 'x' })])).toBe(true)
    }
  })

  it('shield - literal mismatch in development', () => {
    vi.stubGlobal('__TELEFUNC__IS_NON_RUNNABLE_DEV', true)
    try {
      const telefunction = (_a: unknown) => {}
      __applyShield(telefunction, [t.const('ready')])
      expect(shieldApply(telefunction, ['done'])).toBe('[root] > [tuple: element 0] is `done` but should be `ready`.')
      expect(shieldApply(telefunction, [{ toString: 'label' }])).toBe(
        '[root] > [tuple: element 0] is `object` but should be `ready`.',
      )
    } finally {
      vi.unstubAllGlobals()
    }
  })

  const t = shield.type
  const myTelefunctionShield = [
    { a: t.number },
    t.or(t.string, t.number, t.const(null), {
      b: t.number,
      arr: t.tuple(t.number, t.const(undefined), t.or(t.const(1), t.const(true))),
    }),
    t.optional(t.array(t.number)),
  ] as const
  it('shield - full', () => {
    __applyShield(myTelefunction, [...myTelefunctionShield])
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

  function testTypescriptBuiltin() {
    const t = shield.type
    const onNewTodo = shield(t.string, t.optional(t.number), async (text, priority) => {
      expectTypeOf(text).toEqualTypeOf<string>()
      expectTypeOf(priority).toEqualTypeOf<number | undefined>()
    })
    expectTypeOf(onNewTodo).parameters.toEqualTypeOf<[string, (number | undefined)?]>()
    shield(t.tuple(t.string, t.number), async (pair) => {
      expectTypeOf(pair).toEqualTypeOf<[string, number]>()
    })
    // @ts-expect-error A telefunction is called without `this`
    shield(t.string, async function (this: { x: number }, _s) {})
    // @ts-expect-error A schema of another library goes in a `{ field: schema }` object passed to shield()
    t.array(string)

    function myTelefunction(
      _a: { a: number },
      _b: string | number | null | { b: number; arr: [number, undefined, 1 | true] },
      _c: number[] | undefined,
    ) {}
    const myTelefunctionTuple = t.tuple(...myTelefunctionShield)
    expectTypeOf<shield.infer<typeof myTelefunctionTuple>>().toEqualTypeOf<Parameters<typeof myTelefunction>>()
    const status = t.or(t.const('open'), t.const('done'))
    const tags = t.object(t.nullable(t.date))
    expectTypeOf<shield.infer<typeof status>>().toEqualTypeOf<'open' | 'done'>()
    expectTypeOf<shield.infer<typeof tags>>().toEqualTypeOf<Record<string, Date | null>>()
    expectTypeOf<shield.infer<typeof t.any>>().toEqualTypeOf<any>()
    expectTypeOf<shield.infer<typeof t.never>>().toEqualTypeOf<never>()
  }

  function testTypescriptStandardSchema() {
    const t = shield.type
    const addTodo = shield(string, { title: trimmed, priority }, async (id, todo) => {
      expectTypeOf(id).toEqualTypeOf<string>()
      expectTypeOf(todo).toEqualTypeOf<{ title: string; priority: 'low' | 'high' }>()
    })
    expectTypeOf(addTodo).parameters.toEqualTypeOf<[string, { title: string; priority?: 'low' | 'high' | undefined }]>()
    const upload = { title: string, file: t.file, count: t.optional(t.number) }
    expectTypeOf<shield.infer<typeof upload>>().toEqualTypeOf<{
      title: string
      file: File
      count?: number | undefined
    }>()
    expectTypeOf<shield.infer<typeof priority>>().toEqualTypeOf<'low' | 'high'>()
    // @ts-expect-error Standard Schemas go without the array
    shield([string], async () => {})
    const key = Symbol('key')
    // @ts-expect-error A field is a string
    shield({ [key]: string }, async () => {})
  }

  // Let TS believe that `testTypescript*` are not dangling
  if (1 !== 1) {
    testTypescriptBuiltin()
    testTypescriptStandardSchema()
  }
})
