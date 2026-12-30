import { shield } from '../shield.js'
import type { StandardSchemaV1 } from './schema/StandardSchema.js'
import { ShieldValidationError } from '../../../shared/ShieldValidationError.js'
import { getContext, provideTelefuncContext } from '../context/getContext.js'
import { expect, expectTypeOf, describe, it, onTestFinished } from 'vitest'

// A Standard Schema V1, as Zod, Valibot or ArkType make one
const schema = <Input, Output = Input>(
  validate: StandardSchemaV1.Props<Input, Output>['validate'],
): StandardSchemaV1<Input, Output> => ({ '~standard': { version: 1, vendor: 'test', validate } })
// Like `z.string().trim()`
const trimmed = schema<string>((value) => {
  if (typeof value === 'string') return { value: value.trim() }
  return { issues: [{ message: 'Expected a string' }] }
})
// Like `z.enum(['low', 'high']).default('low')`
const priority = schema<'low' | 'high' | undefined, 'low' | 'high'>((value) => {
  if (value === undefined) return { value: 'low' }
  if (value === 'low' || value === 'high') return { value }
  return { issues: [{ message: 'Expected low or high' }] }
})

describe('shield', () => {
  it('checks optional arguments and treats a tuple as one argument', async () => {
    const t = shield.type
    const onNewTodo = shield(t.string, t.optional(t.number), async (text, priority) => [text, priority])
    expectTypeOf(onNewTodo).parameters.toEqualTypeOf<[string, (number | undefined)?]>()
    expect(await onNewTodo('a')).toStrictEqual(['a', undefined])
    expect(await onNewTodo('a', 1)).toStrictEqual(['a', 1])
    // @ts-expect-error The priority must be a number.
    await expect(onNewTodo('a', false)).rejects.toThrow('1: Expected `number | undefined`, got `boolean`')

    const onPair = shield(t.tuple(t.string, t.number), async (pair) => pair)
    expectTypeOf(onPair).parameters.toEqualTypeOf<[[string, number]]>()
    expect(await onPair(['a', 1])).toStrictEqual(['a', 1])
    // @ts-expect-error The tuple is one argument
    await expect(onPair('a', 1)).rejects.toThrow('Got 2 arguments, expected at most 1')

    // @ts-expect-error Only built-in schemas can be nested in optional().
    expect(() => t.optional({ title: trimmed })).toThrow('[shield.type] The optional() argument.title')
  })

  it('leaves out undeclared fields without changing the input', async () => {
    const t = shield.type
    const S = { name: t.string }
    const person = { name: 'a' }
    expect(await shield(S, async (value) => value)(person)).toBe(person)
    const cases = [
      [t.optional(S), { name: 'a', toString: 'x' }, { name: 'a' }],
      [t.array(S), [{ name: 'a', extra: 1 }], [{ name: 'a' }]],
      [
        t.or(t.array(S), t.array({ role: t.optional(t.string) })),
        [{ name: 'a', role: 'b' }],
        [{ name: 'a', role: 'b' }],
      ],
      [t.array({ constructor: t.optional(t.string) }), [{}], [{}]],
      [t.tuple(S), [{ name: 'a', extra: 1 }], [{ name: 'a' }]],
      [t.map(t.string, S), new Map([['k', { name: 'a', extra: 1 }]]), new Map([['k', { name: 'a' }]])],
      [t.set(S), new Set([{ name: 'a', extra: 1 }]), new Set([{ name: 'a' }])],
    ] as const
    for (const [shieldArg, input, parsed] of cases) {
      const inputCopy = structuredClone(input)
      // @ts-expect-error The inputs include undeclared fields and readonly tuples.
      expect(await shield(shieldArg, async (x) => x)(input)).toStrictEqual(parsed)
      expect(input).toStrictEqual(inputCopy)
    }

    const record = shield(t.object(S), async (x) => x.constructor)
    const input = { constructor: { name: 'a', extra: 1 } }
    expect(await record(input)).toStrictEqual({ name: 'a' })
    const update = shield(t.or({ id: t.number }, { id: t.number, title: t.string }), async (x) => x)
    expect(await update({ id: 1, title: 'x' })).toStrictEqual({ id: 1, title: 'x' })
    // @ts-expect-error A numeric title is dropped.
    expect(await update({ id: 1, title: 5 })).toStrictEqual({ id: 1 })
  })

  it('passes the values parsed by Standard Schemas to the handler', async () => {
    const addTodo = shield({ title: trimmed, priority }, async (todo) => todo)
    expectTypeOf(addTodo).parameters.toEqualTypeOf<[{ title: string; priority?: 'low' | 'high' | undefined }]>()
    expectTypeOf(addTodo).returns.resolves.toEqualTypeOf<{ title: string; priority: 'low' | 'high' }>()
    const input = { title: '  hi  ', admin: true }
    expect(await addTodo(input)).toStrictEqual({ title: 'hi', priority: 'low' })
    // @ts-expect-error The title must be a string.
    await expect(addTodo({ title: 5 })).rejects.toThrow('0.title: Expected a string')

    const t = shield.type
    const special = shield({ ['__proto__']: trimmed, note: t.optional(t.string) }, async (value) => value)
    const parsed = await special(JSON.parse('{"__proto__":"a"}'))
    expect(Object.keys(parsed)).toEqual(['__proto__'])
    expect(Object.getPrototypeOf(parsed)).toBe(Object.prototype)
    expect(parsed.__proto__).toBe('a')
    // @ts-expect-error A schema can only have string keys.
    expect(() => shield({ [Symbol('key')]: trimmed }, async () => {})).toThrow('symbol key')
  })

  it('reports the first rejection even when the next schema throws', async () => {
    const asyncReject = schema<string>(async () => {
      throw new Error('Async')
    })
    const syncThrow = schema<string>(() => {
      throw new Error('Sync')
    })
    await expect(shield(asyncReject, syncThrow, async () => {})('a', 'b')).rejects.toThrow('Async')
  })

  const length = schema<string, number>(async (value) => {
    if (typeof value === 'string') return { value: value.length }
    return { issues: [{ message: 'Expected a string' }] }
  })

  it('preserves the caller context through asynchronous validation and iteration', async () => {
    const getUser = shield(length, async () => getContext<{ user: string }>().user)
    expect(await provideTelefuncContext({ user: 'a' }, () => getUser('b'))).toBe('a')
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
  })

  it('forwards next, throw and return in order after validation', async () => {
    let ended = false
    async function* answer(n: number): AsyncGenerator<number, string, number> {
      try {
        const sent = yield n
        return `answer ${sent}`
      } catch {
        yield -1
        return 'failed'
      } finally {
        ended = true
      }
    }
    const ask = shield(length, (n) => answer(n))
    const result = ask('word')
    expect(await result.next()).toEqual({ value: 4, done: false })
    expect(await result.next(7)).toEqual({ value: 'answer 7', done: true })

    const failed = ask('ab')
    const first = failed.next()
    const thrown = failed.throw(new Error('fail'))
    expect(await first).toEqual({ value: 2, done: false })
    expect(await thrown).toEqual({ value: -1, done: false })

    const stopped = ask('ab')
    await new Promise((resolve) => setImmediate(resolve))
    ended = false
    const next = stopped.next()
    const end = stopped.return('stop')
    expect(await next).toEqual({ value: 2, done: false })
    expect(await end).toEqual({ value: 'stop', done: true })
    expect(ended).toBe(true)
  })

  it('lets the caller handle a failed validation or generator factory on first read', async () => {
    const count = shield(length, async function* (n) {
      yield n
    })
    // @ts-expect-error The schema takes a string.
    const invalidCount = () => count(1)
    await expect(invalidCount()).rejects.toThrow(ShieldValidationError)
    const unhandled: unknown[] = []
    const onUnhandled = (reason: unknown) => unhandled.push(reason)
    process.on('unhandledRejection', onUnhandled)
    onTestFinished(() => void process.off('unhandledRejection', onUnhandled))
    const factory = shield(shield.type.string, (): AsyncGenerator<number> => {
      throw new Error('bad')
    })
    // @ts-expect-error The schema takes a string.
    await expect(factory(1).next()).rejects.toThrow(ShieldValidationError)
    const [failed, invalid] = [factory('bad'), invalidCount()]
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
    const call = (change: object) => expect(todo({ ...valid, ...change })).rejects
    await call({ title: null, tags: {} }).toThrow(
      '0.title: Expected `string`, got `null`; 0.tags: Expected `array`, got `object`',
    )
    await call({ tags: [{ id: 1 }, {}] }).toThrow('0.tags.1.id: Expected `number`, got `undefined`')
    await call({ at: new Map([['a', 'b']]) }).toThrow('0.at.0.1: Expected `date`, got `string`')
    const answer = shield(t.or(t.const('yes'), t.const(42), t.nullable({ no: t.string })), async () => {})
    // @ts-expect-error The choices are yes, 42 or a nullable object.
    await expect(answer('no')).rejects.toThrow('0: Expected `"yes" | 42 | object | null`, got `string`')
  })

  it('infers types from schemas', () => {
    const t = shield.type
    // @ts-expect-error A telefunction is called without `this`
    shield(t.string, async function (this: { x: number }, _s) {})
    const status = t.or(t.const('open'), t.const('done'))
    const tags = t.object(t.nullable(t.date))
    expectTypeOf<shield.infer<typeof status>>().toEqualTypeOf<'open' | 'done'>()
    expectTypeOf<shield.infer<typeof tags>>().toEqualTypeOf<Record<string, Date | null>>()
    expectTypeOf<shield.infer<typeof t.any>>().toEqualTypeOf<any>()
    expectTypeOf<shield.infer<typeof t.never>>().toEqualTypeOf<never>()
    const upload = { title: trimmed, file: t.file, count: t.optional(t.number) }
    expectTypeOf<shield.infer<typeof upload>>().toEqualTypeOf<{
      title: string
      file: File
      count?: number | undefined
    }>()
    expectTypeOf<shield.infer<typeof priority>>().toEqualTypeOf<'low' | 'high'>()
    // @ts-expect-error Standard Schemas go without the array
    expect(() => shield([trimmed], async () => {})).toThrow()
  })
})
