import { describe, expect, expectTypeOf, it, vi } from 'vitest'
import { setFlagsFromString } from 'node:v8'
import { runInNewContext } from 'node:vm'
import { shield } from '../shield.js'
import { getContext, provideTelefuncContext } from '../context/getContext.js'
import { ShieldValidationError } from '../../../shared/ShieldValidationError.js'
import { isAsyncGenerator } from '../../../utils/isAsyncGenerator.js'
import { LazyBlob, LazyFile } from '../../../wire-protocol/values/LazyFile.js'
import type { Telefunctions } from '../runTelefunc/valueCatalog.js'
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
    const symbolPath = schema<string>(() => ({
      issues: [{ message: 'Bad', path: [Symbol('a'), { key: Symbol('b') }] }],
    }))
    await expect(shield(symbolPath, async () => {})('a')).rejects.toThrow('0.Symbol(a).Symbol(b): Bad')
    // Like ArkType, whose issues read their message through a getter
    class Issue {
      get message() {
        return 'must be a string (was a number)'
      }
    }
    const getterMessage = schema<string>(() => ({ issues: [new Issue()] }))
    await expect(shield(getterMessage, async () => {})('a')).rejects.toThrow('0: must be a string (was a number)')
  })

  it('returns a plain promise when an async handler rejects', async () => {
    const fail = shield(string, async () => {
      throw new Error('boom')
    })
    const pending = fail('x')
    expect(pending.constructor).toBe(Promise)
    expect(isAsyncGenerator(pending)).toBe(false)
    await expect(pending).rejects.toThrow('boom')
  })

  it('returns a promise with catch and finally when the handler returns a thenable', async () => {
    const lookup = shield(string, (id) => {
      const result = id === 'missing' ? Promise.reject(new Error('Missing order')) : Promise.resolve({ id })
      return { then: result.then.bind(result) }
    })
    const found = lookup('42')
    const done = vi.fn()
    expect(await found.finally(done)).toEqual({ id: '42' })
    expect(done).toHaveBeenCalledOnce()
    expect(await lookup('missing').catch((error: Error) => error.message)).toBe('Missing order')
    expect(found).toBeInstanceOf(Promise)
  })

  it('refuses more arguments than it has schemas, before any validator runs', async () => {
    const validate = vi.fn(() => ({ value: 'a' }))
    const greet = shield(schema<string>(validate), async () => {})
    await expect((greet as (...args: unknown[]) => Promise<void>)('a', 'b')).rejects.toThrow(
      'Expected at most 1 arguments, got 2',
    )
    expect(validate).not.toHaveBeenCalled()
  })

  it("rejects with a validator's own error, and leaves no unhandled rejection when two validators fail", async () => {
    const unhandled = vi.fn()
    process.on('unhandledRejection', unhandled)
    const rejecting = schema<string>(async () => {
      throw new Error('Rejected')
    })
    const throwing = schema<string>(() => {
      throw new Error('Thrown')
    })
    await expect(shield(rejecting, throwing, async () => {})('a', 'b')).rejects.toThrow('Thrown')
    await expect(shield(rejecting, async () => {})('a')).rejects.toThrow('Rejected')
    await new Promise((resolve) => setTimeout(resolve, 10))
    process.off('unhandledRejection', unhandled)
    expect(unhandled).not.toHaveBeenCalled()
  })

  it('takes only the declared fields of a plain object, as own properties', async () => {
    const payload = JSON.parse('{"title":"x","admin":true,"__proto__":{"polluted":true},"constructor":{"a":1}}')
    expect(await addTodo(payload)).toStrictEqual({ title: 'x', priority: 'low' })
    expect(({} as Record<string, unknown>).polluted).toBe(undefined)
    const prototypeNamed = shield({ ['__proto__']: string, constructor: optionalNumber }, async (value) => value)
    const parsed = await prototypeNamed(JSON.parse('{"__proto__":"own"}'))
    expect(Object.getOwnPropertyNames(parsed)).toEqual(['__proto__'])
    expect(Object.getPrototypeOf(parsed)).toBe(Object.prototype)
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
    expect(() => shield({ [Symbol('title')]: string }, async () => {})).toThrow('should have string keys only')
    // @ts-expect-error A number is no schema
    expect(() => shield({ title: 42 }, async () => {})).toThrow('argument 0.title should be a schema')
  })

  it("calls the telefunction with the caller's `this` and the context of the call", async () => {
    const owner = {
      prefix: '>',
      greet: shield(delayedString, async function (this: { prefix: string }, name) {
        return `${this.prefix}${name} ${getContext<{ user: string }>().user}`
      }),
    }
    const contextOfValidator = schema<string>((value) => ({ value: `${value}:${getContext<{ user: string }>().user}` }))
    const greetValidated = shield(contextOfValidator, async (name) => name)
    expect(await provideTelefuncContext({ user: 'Alice' }, () => owner.greet('Bob'))).toBe('>Bob Alice')
    const extracted = owner.greet
    // @ts-expect-error The telefunction reads its `this`, which a call without its receiver lacks
    await expect(extracted('Bob')).rejects.toThrow(TypeError)
    expect(await provideTelefuncContext({ user: 'Alice' }, () => greetValidated('Bob'))).toBe('Bob:Alice')
  })

  const hasNativeAsyncDispose = Symbol.asyncDispose in (async function* () {})()
  for (const validation of [string, delayedString]) {
    const timing = validation === string ? 'at once' : 'after an await'
    it(`returns the async generator of the telefunction, whose arguments validate ${timing}`, async () => {
      const done = vi.fn()
      async function* count(n: number) {
        try {
          for (let i = 1; i <= n; i++) yield i
        } catch (err) {
          yield `caught ${(err as Error).message}`
        } finally {
          done()
        }
      }
      const native = shield(validation, async function* (n) {
        yield* count(Number(n))
      })
      const factory = shield(validation, (n) => count(Number(n)))
      for (const counter of [native, factory]) {
        const numbers: unknown[] = []
        for await (const n of counter('3')) numbers.push(n)
        expect(numbers).toEqual([1, 2, 3])
        const returned = counter('3')
        expect(await returned.next()).toEqual({ value: 1, done: false })
        expect(await returned.return(undefined)).toEqual({ value: undefined, done: true })
        const thrown = counter('3')
        await thrown.next()
        expect(await thrown.throw(new Error('stop'))).toEqual({ value: 'caught stop', done: false })
        expect(await thrown.next()).toEqual({ value: undefined, done: true })
        if (hasNativeAsyncDispose || timing === 'after an await') {
          await using disposed = counter('3')
          expect(await disposed.next()).toEqual({ value: 1, done: false })
        }
        await expect(counter(3 as never).next()).rejects.toBeInstanceOf(ShieldValidationError)
      }
      expect(done).toHaveBeenCalledTimes(hasNativeAsyncDispose || timing === 'after an await' ? 8 : 6)
    })

    it(`runs the async generator with the context of the call, whose arguments validate ${timing}`, async () => {
      async function* greet(name: string) {
        yield `${getContext<{ greeting: string }>().greeting} ${name}`
      }
      const native = shield(validation, async function* (name) {
        yield `${getContext<{ greeting: string }>().greeting} ${name}`
      })
      const factory = shield(validation, (name) => greet(name))
      const compiled = shield(validation, (name) => compiledForEs2017(greet(name)))
      const babel = shield(validation, (name) => compiledByBabel(greet(name)))
      for (const greeter of [native, factory, compiled, babel]) {
        const iterator = provideTelefuncContext({ greeting: 'Created' }, () => greeter('Ann'))
        const first = await provideTelefuncContext({ greeting: 'Hi' }, () => iterator.next())
        expect(first).toEqual({ value: 'Hi Ann', done: false })
      }
    })

    it(`rejects the first read of an async generator whose arguments fail ${timing}, however late it comes`, async () => {
      const unhandled = vi.fn()
      process.on('unhandledRejection', unhandled)
      async function* echo(text: string) {
        yield text
      }
      const native = shield(validation, async function* (text) {
        yield text
      })
      const factory = shield(validation, (text) => echo(text))
      for (const rows of [native, factory]) {
        const iterator = rows(3 as never)
        await new Promise((resolve) => setTimeout(resolve, 10))
        await expect(iterator.next()).rejects.toBeInstanceOf(ShieldValidationError)
      }
      process.off('unhandledRejection', unhandled)
      expect(unhandled).not.toHaveBeenCalled()
    })
  }

  it('keeps neither the context nor the arguments of the call in a kept result, once it settles or its async generator ends', async () => {
    const lookup = shield(string, async (id) => id)
    const nameOf = shield(
      schema<{ name: string }>((value) => ({ value: value as { name: string } })),
      async (user) => user.name,
    )
    const rows = shield(delayedString, async function* (id) {
      yield id
    })
    const failing = shield(string, async function* (id) {
      yield id
      throw new Error('Gone')
    })
    const cache: unknown[] = []
    const users: WeakRef<object>[] = []
    function callAs<Result>(call: (user: { name: string }) => Result): Result {
      const user = { name: 'Ann' }
      users.push(new WeakRef(user))
      const result = provideTelefuncContext({ user }, () => call(user))
      cache.push(result)
      return result
    }
    expect(await callAs(() => lookup('a'))).toBe('a')
    expect(await callAs((user) => nameOf(user))).toBe('Ann')
    await expect(callAs(() => lookup(1 as never))).rejects.toBeInstanceOf(ShieldValidationError)
    for await (const id of callAs(() => rows('b'))) expect(id).toBe('b')
    const failed = callAs(() => failing('c'))
    await failed.next()
    await expect(failed.next()).rejects.toThrow('Gone')
    await collectGarbage()
    expect(cache).toHaveLength(5)
    expect(users.map((user) => user.deref())).toEqual([undefined, undefined, undefined, undefined, undefined])
  })

  it('returns the async generator that the caller awaited, whose steps run with the context of their caller', async () => {
    async function* rows(id: string) {
      yield `${getContext<{ user: { name: string } }>().user.name} ${id}`
      yield id
    }
    const open = shield(string, async (id) => rows(id))
    const cache: unknown[] = []
    const users: WeakRef<object>[] = []
    async function readAs(name: string) {
      const user = { name }
      users.push(new WeakRef(user))
      const pending = provideTelefuncContext({ user }, () => open('1'))
      cache.push(pending)
      const iterator = await pending
      const first = await provideTelefuncContext({ user }, () => iterator.next())
      const read = [first.value]
      for await (const row of iterator) read.push(row)
      return read
    }
    for (let i = 0; i < 50; i++) expect(await readAs(`user${i}`)).toEqual([`user${i} 1`, '1'])
    await collectGarbage()
    expect(cache).toHaveLength(50)
    expect(users.filter((user) => user.deref()).length).toBe(0)
  })

  it('returns a stream that is also an async generator as it is', async () => {
    const openStream = (text: string) => new IterableStream({ start: (stream) => stream.enqueue(text) })
    for (const open of [shield(string, async (text) => openStream(text)), shield(string, openStream)]) {
      const outsideRequest = await open('a')
      const insideRequest = await provideTelefuncContext({ user: 'Ann' }, () => open('b'))
      for (const [stream, text] of [
        [outsideRequest, 'a'],
        [insideRequest, 'b'],
      ] as const) {
        expect(stream).toBeInstanceOf(IterableStream)
        const reader = stream.getReader()
        expect(await reader.read()).toEqual({ done: false, value: text })
        await reader.cancel()
      }
    }
  })

  it.each([
    { schema: string, timing: 'at once' },
    { schema: delayedString, timing: 'after an await' },
  ])('returns a promise for an iterable readable stream when validation finishes $timing', async ({ schema }) => {
    const open = shield(schema, (text) => new IterableStream({ start: (stream) => stream.enqueue(text) }))
    const first = await open('order').then(async (stream) => {
      const reader = stream.getReader()
      try {
        return await reader.read()
      } finally {
        await reader.cancel()
        reader.releaseLock()
      }
    })
    expect(first).toEqual({ done: false, value: 'order' })
  })

  it('returns either of two async generators as it is', async () => {
    const rows = shield(string, (id) => (id ? archivedRows() : liveRows()))
    const read: unknown[] = []
    for await (const row of rows('a')) read.push(row)
    expect(read).toEqual([{ reason: 'retired' }])
  })

  it('iterates generators with own properties and awaits streams after sync or async validation', async () => {
    async function* rows(text: string): AsyncGenerator<string, number, boolean | undefined> {
      yield text
      return 1
    }

    for (const validation of [string, delayedString]) {
      const readRows = shield(validation, (text) => Object.assign(rows(text), { label: 'orders' }))
      const result = readRows('order')
      expectTypeOf(result).toEqualTypeOf<AsyncGenerator<string, number, boolean | undefined>>()
      if (1 !== 1) {
        // @ts-expect-error A generator with an own property is still iterable directly
        result.then(() => {})
      }
      const read: string[] = []
      for await (const row of result) read.push(row)
      expect(read).toEqual(['order'])

      const plain = new ReadableStream<string>()
      const iterable = new IterableStream()
      const openPlain = shield(validation, async () => plain)
      const openIterable = shield(validation, () => iterable)
      expectTypeOf(openPlain).returns.toEqualTypeOf<Promise<ReadableStream<string>>>()
      expectTypeOf(openIterable).returns.toEqualTypeOf<Promise<IterableStream>>()
      expect(await openPlain('order')).toBe(plain)
      expect(await openIterable('order')).toBe(iterable)

      const openPromise = shield(validation, async (text) => text)
      const openThenable = shield(validation, (text): PromiseLike<string> => {
        const value = Promise.resolve(text)
        return { then: value.then.bind(value) }
      })
      expectTypeOf(openPromise).returns.toEqualTypeOf<Promise<string>>()
      expectTypeOf(openThenable).returns.toEqualTypeOf<Promise<string>>()
      expect(await openPromise('order')).toBe('order')
      expect(await openThenable('order')).toBe('order')
    }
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
    const thenable = shield(string, (_id): PromiseLike<number> => Promise.resolve(1))
    expectTypeOf(thenable).returns.toEqualTypeOf<Promise<number>>()
    const stream = shield(string, async function* (_id) {
      yield 1
    })
    expectTypeOf(stream).returns.toEqualTypeOf<AsyncGenerator<number, void, any>>()
    const open = shield(string, (text) => new IterableStream({ start: (stream) => stream.enqueue(text) }))
    expectTypeOf(open).returns.toEqualTypeOf<Promise<IterableStream>>()
    const telefunctions: Telefunctions = { addTodo, list, thenable, stream, open }
    expect(Object.keys(telefunctions)).toHaveLength(5)
    const schemas = [string, string]
    // @ts-expect-error A spread array has no fixed length to check calls against
    shield(...schemas, async () => {})
    // @ts-expect-error A telefunction returns a promise or an async generator
    shield(string, (id) => id)
    // @ts-expect-error A plain ReadableStream must be returned through a promise
    shield(string, () => new ReadableStream())
    // @ts-expect-error The parsed argument is a string
    shield(string, async (_id: number) => {})
  })
})

async function collectGarbage() {
  setFlagsFromString('--expose-gc')
  const gc: () => void = runInNewContext('gc')
  // A WeakRef keeps its target until the current task ends
  await new Promise((resolve) => setTimeout(resolve, 0))
  gc()
}

async function* liveRows() {
  yield { stock: 3 }
}
async function* archivedRows() {
  yield { reason: 'retired' }
}

// Like LangChain's `IterableReadableStream`
class IterableStream extends ReadableStream<string> {
  private reader: ReadableStreamDefaultReader<string> | undefined
  async next() {
    const { done, value } = await (this.reader ??= this.getReader()).read()
    return done ? ({ done, value: undefined } as const) : { done, value }
  }
  async return() {
    await (this.reader ??= this.getReader()).cancel()
    return { done: true, value: undefined } as const
  }
  async throw(err: unknown): Promise<never> {
    await this.return()
    throw err
  }
  async [Symbol.asyncDispose]() {
    await this.return()
  }
  [Symbol.asyncIterator]() {
    return this
  }
}

/** What TypeScript compiles an `async function*` to for ES2017: a plain object */
function compiledForEs2017<T>(generator: AsyncGenerator<T>): AsyncGenerator<T> {
  const compiled = {
    next: (...args: [] | [unknown]) => generator.next(...args),
    return: (value?: unknown) => generator.return(value),
    throw: (err?: unknown) => generator.throw(err),
    [Symbol.asyncIterator]: () => compiled,
  }
  return compiled as AsyncGenerator<T>
}

/** What Babel compiles an `async function*` to: an instance with its own `_invoke`, and the protocol on its prototype */
function compiledByBabel<T>(generator: AsyncGenerator<T>): AsyncGenerator<T> {
  return new BabelAsyncGenerator(generator) as unknown as AsyncGenerator<T>
}
class BabelAsyncGenerator<T> {
  _invoke: (method: 'next' | 'return' | 'throw', arg: unknown) => Promise<IteratorResult<T>>
  constructor(generator: AsyncGenerator<T>) {
    this._invoke = (method, arg) => generator[method](arg as never)
  }
  next(arg?: unknown) {
    return this._invoke('next', arg)
  }
  return(arg?: unknown) {
    return this._invoke('return', arg)
  }
  throw(arg?: unknown) {
    return this._invoke('throw', arg)
  }
  [Symbol.asyncIterator]() {
    return this
  }
}
