import { shield } from '../shield.js'
import type { StandardSchemaV1 } from './schema/StandardSchema.js'
import { ShieldValidationError } from '../../../shared/ShieldValidationError.js'
import { getContext, provideTelefuncContext } from '../context/getContext.js'
import { expect, expectTypeOf, describe, it, onTestFinished } from 'vitest'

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
  it('shield - shield.type', async () => {
    const t = shield.type
    const onNewTodo = shield(t.string, t.optional(t.number), async (text, priority) => [text, priority])
    expect(await onNewTodo('a')).toStrictEqual(['a', undefined])
    expect(await onNewTodo('a', 1)).toStrictEqual(['a', 1])
    await expect(onNewTodo(1 as never)).rejects.toThrow('0: Expected `string`, got `number`')
    await expect(onNewTodo('a', false as never)).rejects.toThrow('1: Expected `number | undefined`, got `boolean`')

    const onPair = shield(t.tuple(t.string, t.number), async (pair) => pair)
    expect(await onPair(['a', 1])).toStrictEqual(['a', 1])
    // @ts-expect-error The tuple is one argument
    await expect(onPair('a', 1)).rejects.toThrow('Got 2 arguments, expected at most 1')

    expect(() => t.array(string as never)).toThrow('[shield.type] The array() argument')
    expect(() => t.optional({ title: string } as never)).toThrow('[shield.type] The optional() argument.title')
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
      [t.map(t.string, S), new Map([['k', { name: 'a', extra: 1 }]]), new Map([['k', { name: 'a' }]])],
      [t.set(S), new Set([{ name: 'a', extra: 1 }]), new Set([{ name: 'a' }])],
    ] as const
    for (const [shieldArg, input, parsed] of cases) {
      const inputCopy = structuredClone(input)
      expect(await shield(shieldArg, async (x) => x)(input as never)).toStrictEqual(parsed)
      expect(input).toStrictEqual(inputCopy)
    }
    const record = shield(t.object(S), async (x) => x.constructor)
    expect(await record({ constructor: { name: 'a', extra: 1 } } as never)).toStrictEqual({ name: 'a' })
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

  it('says where a value is of the wrong type', async () => {
    const t = shield.type
    const todo = shield(
      { title: t.string, tags: t.array({ id: t.number }), at: t.map(t.string, t.date) },
      async () => {},
    )
    const valid = { title: 'a', tags: [{ id: 1 }], at: new Map() }
    await todo(valid)
    const call = (change: object) => expect(todo({ ...valid, ...change })).rejects
    await call({ title: 1 }).toThrow('0.title: Expected `string`, got `number`')
    await call({ title: null, tags: {} }).toThrow(
      '0.title: Expected `string`, got `null`; 0.tags: Expected `array`, got `object`',
    )
    await call({ tags: [{ id: 1 }, {}] }).toThrow('0.tags.1.id: Expected `number`, got `undefined`')
    await call({ at: new Map([['a', 'b']]) }).toThrow('0.at.0.1: Expected `date`, got `string`')
    const answer = shield(t.or(t.const('yes'), t.const(42), t.nullable({ no: t.string })), async () => {})
    await expect(answer('no' as never)).rejects.toThrow('0: Expected `"yes" | 42 | object | null`, got `string`')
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
  it('shield - full', async () => {
    const onCall = shield(...myTelefunctionShield, async () => true)
    expect(await onCall({ a: 1 }, 'b', [22, 33])).toBe(true)
    expect(await onCall({ a: 0 }, null, [])).toBe(true)
    expect(await onCall({ a: -Infinity }, { b: 42, arr: [1, undefined, true] }, [22, 33, 44])).toBe(true)
    expect(await onCall({ a: 0 }, '')).toBe(true)
    const isRefused = async (...args: unknown[]) => {
      await expect(onCall(...(args as Parameters<typeof onCall>))).rejects.toThrow(ShieldValidationError)
    }
    await isRefused({ a: '' }, '')
    await isRefused({ a: 0 })
    await isRefused({ a: 0 }, { b: 42, arr: [1, undefined, 2] })
    await isRefused({ a: 0 }, '', ['a'])
    await isRefused()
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
