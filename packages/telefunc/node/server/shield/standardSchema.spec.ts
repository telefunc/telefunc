import { describe, expect, expectTypeOf, it, vi } from 'vitest'
import { shield } from '../shield.js'
import { getContext, provideTelefuncContext } from '../context/getContext.js'
import { ShieldValidationError } from '../../../shared/ShieldValidationError.js'
import { LazyBlob, LazyFile } from '../../../wire-protocol/values/LazyFile.js'
import type { Telefunctions } from '../runTelefunc/telefunctions.js'
import { delayedString, number, optionalNumber, priority, schema, string, trimmed } from './schemas.fixture.js'

const addTodo = shield({ title: trimmed, priority }, async (todo) => todo)

describe('shield()', () => {
  it('passes the telefunction what the schemas parsed, on a call made on the server', async () => {
    expect(await addTodo({ title: '  hi  ' })).toEqual({ title: 'hi', priority: 'low' })
    const repeat = shield(delayedString, number, async (text, times) => text.repeat(times))
    expect(await repeat('ab', 2)).toBe('abab')
  })

  it('validates native and streamed files and blobs with built-in schemas', async () => {
    const t = shield.type
    const upload = shield(t.file, t.blob, async (file, blob) => ({
      file: { name: file.name, size: file.size, type: file.type, text: await file.text() },
      blob: { size: blob.size, type: blob.type, text: await blob.text() },
    }))
    const options = { type: 'text/plain' }
    const nativeFile = new File(['alpha'], 'note.txt', options)
    const nativeBlob = new Blob(['beta'], options)
    const lazyFile = new LazyFile(5, 'text/plain', 'note.txt', 0, () => new Blob(['alpha']).stream())
    const lazyBlob = new LazyBlob(4, 'text/plain', () => new Blob(['beta']).stream())

    await expect(upload(lazyFile, {} as never)).rejects.toBeInstanceOf(ShieldValidationError)
    await expect(upload(nativeBlob as File, nativeBlob)).rejects.toBeInstanceOf(ShieldValidationError)
    await expect(upload(lazyBlob as never, lazyBlob)).rejects.toBeInstanceOf(ShieldValidationError)
    await expect(upload('note.txt' as never, lazyBlob)).rejects.toBeInstanceOf(ShieldValidationError)
    for (const [file, blob] of [
      [nativeFile, nativeBlob],
      [lazyFile, lazyBlob],
    ] as const) {
      expect(await upload(file, blob)).toEqual({
        file: { name: 'note.txt', size: 5, type: 'text/plain', text: 'alpha' },
        blob: { size: 4, type: 'text/plain', text: 'beta' },
      })
    }
  })

  it('rejects invalid arguments with a ShieldValidationError that says where', async () => {
    await expect(addTodo({ title: 5 } as never)).rejects.toThrow(
      new ShieldValidationError('0.title: Expected a string'),
    )
    const nested = shield(string, { user: { name: string } }, async () => {})
    await expect(nested('a', { user: { name: 1 } } as never)).rejects.toThrow('1.user.name: Expected a string')
    const empty = shield(
      schema<string>(() => ({ issues: [] })),
      async () => {},
    )
    await expect(empty('a')).rejects.toThrow('0: Validation failed')
  })

  it('refuses more arguments than it has schemas, before any validator runs', async () => {
    const validate = vi.fn(() => ({ value: 'a' }))
    const greet = shield(schema<string>(validate), async () => {})
    await expect((greet as (...args: unknown[]) => Promise<void>)('a', 'b')).rejects.toThrow(
      'Expected at most 1 arguments, got 2',
    )
    expect(validate).not.toHaveBeenCalled()
  })

  it('leaves no unhandled rejection when a validator throws after an async one rejected', async () => {
    const asyncReject = schema<string>(async () => {
      throw new Error('Async')
    })
    const syncThrow = schema<string>(() => {
      throw new Error('Sync')
    })
    const unhandled: unknown[] = []
    const onUnhandled = (reason: unknown) => unhandled.push(reason)
    process.on('unhandledRejection', onUnhandled)
    try {
      const handler = vi.fn(async () => {})
      const calls = [
        () => shield(asyncReject, syncThrow, handler)('a', 'b'),
        () => shield({ a: asyncReject, b: syncThrow }, handler)({ a: 'a', b: 'b' }),
        () => shield({ outer: { a: asyncReject }, b: syncThrow }, handler)({ outer: { a: 'a' }, b: 'b' }),
      ]
      for (const call of calls) await expect(call()).rejects.toThrow('Sync')
      await new Promise((resolve) => setTimeout(resolve, 10))
      expect(unhandled).toEqual([])
      expect(handler).not.toHaveBeenCalled()
    } finally {
      process.off('unhandledRejection', onUnhandled)
    }
  })

  it('takes only the declared fields of a plain object, as own properties', async () => {
    const payload = JSON.parse('{"title":"x","admin":true,"__proto__":{"polluted":true},"constructor":{"a":1}}')
    expect(await addTodo(payload)).toStrictEqual({ title: 'x', priority: 'low' })
    expect(await shield({ title: string, note: optionalNumber }, async (x) => x)({ title: 'x' })).toStrictEqual({
      title: 'x',
    })
    expect(({} as Record<string, unknown>).polluted).toBe(undefined)
    for (const notPlain of [[], null, new Date(), new Map(), 'title']) {
      await expect(addTodo(notPlain as never)).rejects.toThrow('0: Expected an object')
    }
  })

  it('refuses what is no schema, at definition', () => {
    // @ts-expect-error A telefunction without arguments needs no shield()
    expect(() => shield(async () => {})).toThrow('Pass at least one schema')
    // @ts-expect-error The telefunction is missing
    expect(() => shield(string)).toThrow('The last argument should be the telefunction')
    // @ts-expect-error `~standard.validate` is missing
    expect(() => shield({ '~standard': { version: 1 } }, async () => {})).toThrow("isn't a Standard Schema V1")
    // @ts-expect-error A number is no schema
    expect(() => shield({ title: 42 }, async () => {})).toThrow('argument 0.title should be a schema')
  })

  it('calls the telefunction and its validators with the context of the call', async () => {
    const greet = shield(delayedString, async (name) => `${name} ${getContext<{ user: string }>().user}`)
    const contextOfValidator = schema<string>(async (value) => {
      await new Promise((resolve) => setTimeout(resolve, 1))
      return { value: `${value}:${getContext<{ user: string }>().user}` }
    })
    const greetValidated = shield(contextOfValidator, async (name) => name)
    expect(await provideTelefuncContext({ user: 'Alice' }, () => greet('Bob'))).toBe('Bob Alice')
    expect(await provideTelefuncContext({ user: 'Alice' }, () => greetValidated('Bob'))).toBe('Bob:Alice')
    const rows = shield(delayedString, async function* (name) {
      yield `${name} ${getContext<{ user: string }>().user}`
    })
    expect(await provideTelefuncContext({ user: 'Alice' }, () => rows('Bob').next())).toEqual({
      value: 'Bob Alice',
      done: false,
    })
  })

  it('returns the async generator of the telefunction, whose first read rejects invalid arguments', async () => {
    const count = shield(delayedString, async function* (n) {
      for (let i = 1; i <= Number(n); i++) yield i
    })
    const numbers: number[] = []
    for await (const n of count('3')) numbers.push(n)
    expect(numbers).toEqual([1, 2, 3])
    await expect(count(3 as never).next()).rejects.toBeInstanceOf(ShieldValidationError)
  })

  it('types the telefunction with what the schemas parse, and its callers with what they accept', () => {
    shield(string, { title: trimmed, priority }, async (id, todo) => {
      expectTypeOf(id).toEqualTypeOf<string>()
      expectTypeOf(todo).toEqualTypeOf<{ title: string; priority: 'low' | 'high' }>()
    })
    expectTypeOf(addTodo).parameters.toEqualTypeOf<[{ title: string; priority?: 'low' | 'high' | undefined }]>()
    expectTypeOf(addTodo).returns.toEqualTypeOf<Promise<{ title: string; priority: 'low' | 'high' }>>()
    const list = shield(string, optionalNumber, async (_id, _limit) => [1])
    expectTypeOf(list).parameters.toEqualTypeOf<[string, (number | undefined)?]>()
    const stream = shield(string, async function* (_id) {
      yield 1
    })
    expectTypeOf(stream).returns.toEqualTypeOf<AsyncGenerator<number, void, unknown>>()
    const telefunctions: Telefunctions = { addTodo, list, stream }
    expect(Object.keys(telefunctions)).toHaveLength(3)
    // @ts-expect-error A telefunction returns a promise or an async generator
    shield(string, (id) => id)
    // @ts-expect-error The parsed argument is a string
    shield(string, async (_id: number) => {})
  })
})
