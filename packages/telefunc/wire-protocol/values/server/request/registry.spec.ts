import { describe, expect, it, onTestFinished, vi } from 'vitest'
import { parse } from '@brillout/json-serializer/parse'
import { stringify } from '@brillout/json-serializer/stringify'
import { serve } from '../../../../node/server/telefunc.js'
import { shield } from '../../../../node/server/shield.js'
import { registerTelefunction } from '../../../../node/server/runTelefunc/loadTelefuncFilesUsingRegistration.js'
import { get } from '../../../../utils/get.js'
import { set } from '../../../../utils/set.js'
import { ProtocolViolationError } from '../../../wire/protocolViolation.js'
import { createStreamingReviver } from '../../client/response/registry.js'
import { createRequestReplacer } from '../../client/request/registry.js'
import { createRequestReviver, resolveDeferredRevivals, type DeferredRevival } from './registry.js'
import type { ClientReviverContext, ServerReviverContext } from '../../types.js'

vi.mock('@brillout/vite-plugin-server-entry/runtime', () => ({ importServerProductionEntry: async () => false }))

type Telefunctions = Record<string, (...args: any[]) => Promise<unknown>>

const file = '/spec/registry.telefunc.ts'

/** Registers `telefunctions` as the exports of `file`, the way the Vite plugin does for a `.telefunc.ts` file. */
const registerTelefunctions = (telefunctions: Telefunctions) => {
  for (const [name, telefunction] of Object.entries(telefunctions)) registerTelefunction(telefunction, name, file)
}

const sendRawRequest = (body: string, telefunctions: Telefunctions) => {
  registerTelefunctions(telefunctions)
  return serve({
    url: '/_telefunc',
    method: 'POST',
    headers: { 'content-type': 'text/plain', 'x-telefunc-request': 'txt' },
    body,
  })
}

describe('request decoder prototype-pollution protection', () => {
  it('blocks pre-auth Object.prototype pollution via nested wire-type metadata before shield() rejects', async () => {
    const consoleError = vi.spyOn(console, 'error').mockImplementation(() => {})
    onTestFinished(() => consoleError.mockRestore())

    const telefunctions = {
      onProtected: shield([shield.type.string], async (name) => `hello ${name}`),
    }

    const propA = '__telefunc_proto_polluted_arg0__'
    const propB = '__telefunc_proto_polluted_root__'

    try {
      // Variant 1: nested !TelefuncFunction: targeting ['args', '0', '__proto__', propA]
      const innerA = `!TelefuncFunction:${JSON.stringify({ channelId: 'inner-a' })}`
      const outerA = `!TelefuncFunction:${JSON.stringify({
        channelId: 'outer-a',
        args: { '0': { ['__proto__']: { [propA]: innerA } } },
      })}`
      const bodyA = JSON.stringify({ file, name: 'onProtected', args: [{}, outerA] })
      const resA = await sendRawRequest(bodyA, telefunctions)
      expect([400, 422]).toContain(resA.statusCode)
      expect(Object.hasOwn(Object.prototype, propA)).toBe(false)
      expect(({} as Record<string, unknown>)[propA]).toBeUndefined()

      // Variant 2: nested !TelefuncFunction: targeting ['args', '__proto__', '__proto__', propB]
      const innerB = `!TelefuncFunction:${JSON.stringify({ channelId: 'inner-b' })}`
      const outerB = `!TelefuncFunction:${JSON.stringify({
        channelId: 'outer-b',
        args: { ['__proto__']: { ['__proto__']: { [propB]: innerB } } },
      })}`
      const bodyB = JSON.stringify({ file, name: 'onProtected', args: ['ok', outerB] })
      const resB = await sendRawRequest(bodyB, telefunctions)
      expect([400, 422]).toContain(resB.statusCode)
      expect(Object.hasOwn(Object.prototype, propB)).toBe(false)
      expect(({} as Record<string, unknown>)[propB]).toBeUndefined()

      // Variant 3: outer wire-type metadata lacks a valid channelId (rejected without polluting)
      const innerC = `!TelefuncFunction:${JSON.stringify({ channelId: 'inner-c' })}`
      const outerC = `!TelefuncFunction:${JSON.stringify({
        args: { '0': { ['__proto__']: { [propA]: innerC } } },
      })}`
      const resC = await sendRawRequest(
        JSON.stringify({ file, name: 'onProtected', args: [{}, outerC] }),
        telefunctions,
      )
      expect([400, 422]).toContain(resC.statusCode)
      expect(Object.hasOwn(Object.prototype, propA)).toBe(false)

      // Variant 4: !Map: re-entry attempt in args
      const mapSmuggle = `!Map:${JSON.stringify({
        args: { '0': { ['__proto__']: { [propA]: `!TelefuncFunction:${JSON.stringify({ channelId: 'inner-d' })}` } } },
      })}`
      const resD = await sendRawRequest(
        JSON.stringify({ file, name: 'onProtected', args: [{}, mapSmuggle] }),
        telefunctions,
      )
      expect(resD.statusCode).toBe(400)
      expect(Object.hasOwn(Object.prototype, propA)).toBe(false)
    } finally {
      delete (Object.prototype as Record<string, unknown>)[propA]
      delete (Object.prototype as Record<string, unknown>)[propB]
    }
  })

  it('blocks pre-auth String.prototype method overwrite via nested wire-type metadata before shield() rejects', async () => {
    const consoleError = vi.spyOn(console, 'error').mockImplementation(() => {})
    onTestFinished(() => consoleError.mockRestore())

    const telefunctions = {
      onProtected: shield([shield.type.string], async (name) => name.trim()),
    }

    const originalTrim = Object.getOwnPropertyDescriptor(String.prototype, 'trim')!
    try {
      const inner = `!TelefuncFunction:${JSON.stringify({ channelId: 'inner-str' })}`
      const outer = `!TelefuncFunction:${JSON.stringify({
        channelId: 'outer-str',
        args: { '0': { ['__proto__']: { trim: inner } } },
      })}`
      const body = JSON.stringify({ file, name: 'onProtected', args: ['  hello  ', outer] })
      const res = await sendRawRequest(body, telefunctions)
      expect([400, 422]).toContain(res.statusCode)
      expect(String.prototype.trim).toBe(originalTrim.value)
      expect('  hello  '.trim()).toBe('hello')
    } finally {
      Object.defineProperty(String.prototype, 'trim', originalTrim)
    }
  })

  it('rejects wire-protocol values at prototype-related paths directly in args', async () => {
    const consoleError = vi.spyOn(console, 'error').mockImplementation(() => {})
    onTestFinished(() => consoleError.mockRestore())

    const telefunctions = {
      onEcho: shield([shield.type.any], async (value) => value),
    }
    const fnWire = `!TelefuncFunction:${JSON.stringify({ channelId: 'direct-proto' })}`
    const payloads = [
      `{"file":${JSON.stringify(file)},"name":"onEcho","args":[{"__proto__":{"isAdmin":${JSON.stringify(fnWire)}}}]}`,
      `{"file":${JSON.stringify(file)},"name":"onEcho","args":[{"constructor":{"prototype":{"isAdmin":${JSON.stringify(fnWire)}}}}]}`,
      `{"file":${JSON.stringify(file)},"name":"onEcho","args":[{"prototype":${JSON.stringify(fnWire)}}]}`,
    ]

    for (const body of payloads) {
      const res = await sendRawRequest(body, telefunctions)
      expect(res.statusCode).toBe(400)
    }
    expect(({} as Record<string, unknown>).isAdmin).toBeUndefined()
  })

  it('preserves valid wire-protocol values including nested functions, blobs, streams, and bang-prefixed metadata', async () => {
    const received: {
      fnType?: string
      nestedFnType?: string
      blobType?: string
      blobSize?: number
      streamIsReadable?: boolean
      fileName?: string
    } = {}

    const telefunctions = {
      // `shield.type.any`: shield() can't describe an object that has an own `constructor` key.
      onAccept: shield(
        [shield.type.any],
        async (input: {
          cb: unknown
          nested: { cb: unknown }
          stream: unknown
          plain: string
          constructor: string
        }) => {
          received.fnType = typeof input.cb
          received.nestedFnType = typeof input.nested.cb
          received.streamIsReadable = input.stream instanceof ReadableStream
          return `${input.plain}:${input.constructor}`
        },
      ),
    }

    const replacer = createRequestReplacer(
      {
        registerFile: () => 0,
        createChannel: () =>
          ({
            id: `ch-${Math.random().toString(36).slice(2)}`,
            listen() {},
            close() {},
            abort() {},
          }) as never,
        sendStream: () => ({
          metadata: { channelId: `st-${Math.random().toString(36).slice(2)}` },
          close() {},
          abort() {},
        }),
      },
      () => {},
      [],
    )

    const body = stringify(
      {
        file,
        name: 'onAccept',
        args: [
          {
            cb: () => 'top',
            nested: { cb: () => 'nested' },
            stream: new ReadableStream(),
            plain: 'ok',
            constructor: 'safe-value',
          },
        ],
      },
      { replacer },
    )

    const res = await sendRawRequest(body, telefunctions)
    expect(res.statusCode).toBe(200)
    expect(await res.getBody()).toBe('{"ret":"ok:safe-value"}')
    expect(received).toEqual({
      fnType: 'function',
      nestedFnType: 'function',
      streamIsReadable: true,
    })

    // File with a name starting with a wire-type prefix round-trips cleanly via createRequestReviver
    const trickyName = '!TelefuncFunction:{"channelId":"not-a-function"}'
    const fileWire = stringify(
      {
        name: 'upload',
        args: [
          new File(['abc'], trickyName, { type: 'text/plain', lastModified: 42 }),
          new Blob(['xy'], { type: 'application/octet-stream' }),
        ],
      },
      { replacer },
    )
    const { reviver, deferreds } = createRequestReviver([])
    const envelope = parse(fileWire, { reviver }) as { args: unknown[] }
    expect(deferreds).toHaveLength(2)
    resolveDeferredRevivals(
      envelope.args,
      deferreds,
      () =>
        ({
          registerFile: () => {},
          consumeFile: () => new ReadableStream(),
          createChannel: () => {
            throw new Error('unexpected createChannel')
          },
          receiveStream: () => {
            throw new Error('unexpected receiveStream')
          },
          validators: new Map(),
        }) satisfies ServerReviverContext,
      ({ value }) => value,
    )
    const [revivedFile, revivedBlob] = envelope.args as [File, Blob]
    received.fileName = revivedFile.name
    received.blobType = revivedBlob.type
    received.blobSize = revivedBlob.size
    expect(received.fileName).toBe(trickyName)
    expect(received.blobType).toBe('application/octet-stream')
    expect(received.blobSize).toBe(2)
  })
})

describe('resolveDeferredRevivals placeholder validation', () => {
  it('refuses to revive or overwrite when the deferred path does not resolve to the exact placeholder entry', () => {
    const revive = vi.fn(() => ({ value: () => {}, close() {}, abort() {} }))
    const forgedEntry: DeferredRevival = {
      type: { prefix: '!TelefuncFunction:', revive },
      metadata: { channelId: 'c' },
      path: ['args', '0', 'target'],
    }
    const args: unknown[] = [{ target: 'not-the-placeholder' }]
    const getContext = (): never => {
      throw new Error('unexpected')
    }

    expect(() => resolveDeferredRevivals(args, [forgedEntry], getContext, ({ value }) => value)).toThrow(
      ProtocolViolationError,
    )
    expect(revive).not.toHaveBeenCalled()
    expect(args[0]).toEqual({ target: 'not-the-placeholder' })
  })
})

describe('createStreamingReviver metadata isolation', () => {
  it('does not re-enter wire revival for nested wire strings inside response metadata', () => {
    const createdChannels: string[] = []
    const handedOutValues: unknown[] = []
    const context: ClientReviverContext = {
      createChannel(opts) {
        createdChannels.push(opts.channelId)
        return { kind: 'channel', channelId: opts.channelId, close() {}, abort() {} } as never
      },
      createBroadcast() {
        throw new Error('unexpected')
      },
      receiveStream() {
        throw new Error('unexpected')
      },
    }
    const reviver = createStreamingReviver(
      context,
      (revived) => {
        handedOutValues.push(revived.value)
        return revived.value
      },
      [],
    )

    const nestedChannel = `!TelefuncChannel:${JSON.stringify({ channelId: 'smuggled-channel' })}`
    const payload = JSON.stringify({
      ret: `!TelefuncChannel:${JSON.stringify({ channelId: 'outer-channel', smuggled: nestedChannel })}`,
    })
    const parsed = parse(payload, { reviver }) as { ret: { channelId: string } }
    expect(parsed.ret.channelId).toBe('outer-channel')
    expect(createdChannels).toEqual(['outer-channel'])
    expect(handedOutValues).toHaveLength(1)
  })
})

describe('set() and get() path traversal hardening', () => {
  it('rejects prototype keys, non-object/null hops, and inherited property traversal in set()', () => {
    const root: Record<string, unknown> = { nested: { ok: 1 }, nil: null, str: 'abc' }
    expect(() => set(root, [], 'x')).toThrow()
    expect(() => set(root, ['__proto__', 'polluted'], 'x')).toThrow()
    expect(() => set(root, ['nested', '__proto__', 'polluted'], 'x')).toThrow()
    expect(() => set(root, ['constructor', 'prototype', 'polluted'], 'x')).toThrow()
    expect(() => set(root, ['nested', 'prototype'], 'x')).toThrow()
    expect(() => set(root, ['nested', 'constructor'], 'x')).toThrow()
    expect(() => set(root, ['nil', 'x'], 'x')).toThrow()
    expect(() => set(root, ['str', 'x'], 'x')).toThrow()
    expect(() => set(root, ['toString', 'x'], 'x')).toThrow()
    expect(() => set(null, ['a'], 'x')).toThrow()
    expect(() => set('primitive', ['0'], 'x')).toThrow()

    // Valid own-property mutation still works
    set(root, ['nested', 'ok'], 2)
    expect((root.nested as { ok: number }).ok).toBe(2)
  })

  it('blocks prototype keys, non-object/null hops, and inherited property traversal in get()', () => {
    const root = { nested: { ok: 42 }, nil: null, str: 'abc' }
    expect(get(root, ['nested', 'ok'])).toBe(42)
    expect(get(root, ['__proto__'])).toBeUndefined()
    expect(get(root, ['constructor'])).toBeUndefined()
    expect(get(root, ['nested', 'constructor'])).toBeUndefined()
    expect(get(root, ['nested', 'prototype'])).toBeUndefined()
    expect(get(root, ['toString'])).toBeUndefined()
    expect(get(root, ['str', '0'])).toBeUndefined()
    expect(get(root, ['str', 'trim'])).toBeUndefined()
    expect(get(root, ['nil', 'x'], 'fallback')).toBe('fallback')
  })
})
