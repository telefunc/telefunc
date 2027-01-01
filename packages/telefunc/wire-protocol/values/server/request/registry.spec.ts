import { WIRE_VERSION } from '../../../constants.js'
import { describe, expect, it, onTestFinished, vi } from 'vitest'
import { stringify } from '@brillout/json-serializer/stringify'
import { createClient } from '../../../../client/createClient.js'
import { Telefunc } from '../../../../serve/node.js'
import { onBug } from '../../../../node/server/runTelefunc/onBug.js'
import { serve } from '../../../../node/server/telefunc.js'
import { shield } from '../../../../node/server/shield.js'
import type { Telefunctions } from '../../../../node/server/runTelefunc/telefunctions.js'
import { createRequestReplacer } from '../../client/request/registry.js'
import type { ClientReplacerContext, ReplacerType, TypeContract } from '../../types.js'

vi.mock('@brillout/vite-plugin-server-entry/runtime', () => ({ importServerProductionEntry: async () => false }))

const sendRawRequest = (body: string, telefunctions: Telefunctions) =>
  serve({
    url: `/_telefunc?wire=${WIRE_VERSION}`,
    method: 'POST',
    headers: { 'content-type': 'text/plain', 'x-telefunc-request': 'txt' },
    body,
    telefunctions,
  })

describe('request decoder prototype-pollution protection', () => {
  it('blocks pre-auth Object.prototype pollution via nested wire-type metadata before shield() rejects', async () => {
    const consoleError = vi.spyOn(console, 'error').mockImplementation(() => {})
    onTestFinished(() => consoleError.mockRestore())

    const telefunctions = {
      protectedFn: shield(shield.type.string, async (name) => `hello ${name}`),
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
      const resA = await sendRawRequest(JSON.stringify({ name: 'protectedFn', args: [{}, outerA] }), telefunctions)
      expect([400, 422]).toContain(resA.statusCode)
      expect(Object.hasOwn(Object.prototype, propA)).toBe(false)
      expect(({} as Record<string, unknown>)[propA]).toBeUndefined()

      // Variant 2: nested !TelefuncFunction: targeting ['args', '__proto__', '__proto__', propB]
      const innerB = `!TelefuncFunction:${JSON.stringify({ channelId: 'inner-b' })}`
      const outerB = `!TelefuncFunction:${JSON.stringify({
        channelId: 'outer-b',
        args: { ['__proto__']: { ['__proto__']: { [propB]: innerB } } },
      })}`
      const resB = await sendRawRequest(JSON.stringify({ name: 'protectedFn', args: ['ok', outerB] }), telefunctions)
      expect([400, 422]).toContain(resB.statusCode)
      expect(Object.hasOwn(Object.prototype, propB)).toBe(false)
      expect(({} as Record<string, unknown>)[propB]).toBeUndefined()

      // Variant 3: outer wire-type metadata lacks a valid channelId (returns 400 without polluting)
      const innerC = `!TelefuncFunction:${JSON.stringify({ channelId: 'inner-c' })}`
      const outerC = `!TelefuncFunction:${JSON.stringify({
        args: { '0': { ['__proto__']: { [propA]: innerC } } },
      })}`
      const resC = await sendRawRequest(JSON.stringify({ name: 'protectedFn', args: [{}, outerC] }), telefunctions)
      expect(resC.statusCode).toBe(400)
      expect(Object.hasOwn(Object.prototype, propA)).toBe(false)

      // Variant 4: !Map: re-entry attempt in args
      const mapSmuggle = `!Map:${JSON.stringify({
        args: { '0': { ['__proto__']: { [propA]: `!TelefuncFunction:${JSON.stringify({ channelId: 'inner-d' })}` } } },
      })}`
      const resD = await sendRawRequest(JSON.stringify({ name: 'protectedFn', args: [{}, mapSmuggle] }), telefunctions)
      expect(resD.statusCode).toBe(400)
      expect(Object.hasOwn(Object.prototype, propA)).toBe(false)

      // Variant 5: own-property __proto__ / constructor wire paths never mutate Object.prototype
      const fnWire = `!TelefuncFunction:${JSON.stringify({ channelId: 'own-proto-key' })}`
      const resE = await sendRawRequest(
        `{"name":"protectedFn","args":[{"__proto__":{${JSON.stringify(propA)}:${JSON.stringify(fnWire)}}}]}`,
        telefunctions,
      )
      expect(resE.statusCode).toBe(400)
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
      protectedFn: shield(shield.type.string, async (name) => name.trim()),
    }

    const originalTrim = Object.getOwnPropertyDescriptor(String.prototype, 'trim')!
    try {
      const inner = `!TelefuncFunction:${JSON.stringify({ channelId: 'inner-str' })}`
      const outer = `!TelefuncFunction:${JSON.stringify({
        channelId: 'outer-str',
        args: { '0': { ['__proto__']: { trim: inner } } },
      })}`
      const res = await sendRawRequest(
        JSON.stringify({ name: 'protectedFn', args: ['  hello  ', outer] }),
        telefunctions,
      )
      expect([400, 422]).toContain(res.statusCode)
      expect(String.prototype.trim).toBe(originalTrim.value)
      expect('  hello  '.trim()).toBe('hello')
    } finally {
      Object.defineProperty(String.prototype, 'trim', originalTrim)
    }
  })

  it('refuses metadata that cannot be written into a message, without reporting a bug', async () => {
    const consoleError = vi.spyOn(console, 'error').mockImplementation(() => {})
    onTestFinished(() => consoleError.mockRestore())
    const bugs: unknown[] = []
    onBug((err) => bugs.push(err))
    const unprintable = { toString: 1, valueOf: 1 }
    const file = { index: 0, size: 1, type: '', name: 'a', lastModified: 0 }
    for (const [prefix, metadata] of [
      ['!TelefuncFile:', { ...file, index: unprintable }],
      ['!TelefuncFile:', { ...file, size: unprintable }],
      ['!TelefuncFile:', { index: unprintable }],
      ['!TelefuncBlob:', { ...file, index: unprintable }],
      ['!TelefuncBlob:', { index: unprintable }],
      ['!TelefuncFunction:', { channelId: unprintable }],
      ['!TelefuncStream:', { channelId: unprintable }],
    ] as const) {
      const arg = prefix + JSON.stringify(metadata)
      const { statusCode } = await sendRawRequest(JSON.stringify({ name: 'on', args: [arg] }), { on: async () => {} })
      expect(statusCode, arg).toBe(400)
    }
    expect(bugs).toEqual([])
  })

  it('preserves real uploads under fields named prototype/constructor and bang-prefixed filenames', async () => {
    const t = shield.type
    const telefunctions = {
      upload: shield(
        { prototype: t.file, constructor: t.blob, nested: { note: t.string } },
        async ({ prototype, constructor, nested }) => ({
          name: prototype.name,
          fileText: await prototype.text(),
          blobText: await constructor.text(),
          note: nested.note,
        }),
      ),
    }
    const server = new Telefunc({ telefunctions })
    const client = createClient<typeof telefunctions>({
      fetch: async (input, init) =>
        (await server.serve({ request: new Request(new URL(String(input), 'http://localhost'), init) }))!,
    })

    const trickyName = '!TelefuncFunction:{"channelId":"not-a-function"}'
    const result = await client.upload({
      prototype: new File(['sketch-bytes'], trickyName, { type: 'text/plain', lastModified: 42 }),
      constructor: new Blob(['blob-bytes'], { type: 'application/octet-stream' }),
      nested: { note: 'ok' },
    })
    expect(result).toMatchObject({
      name: trickyName,
      fileText: 'sketch-bytes',
      blobText: 'blob-bytes',
      note: 'ok',
    })
  })
})

describe('request encoder', () => {
  it('rejects nesting a request wire type inside another request type metadata on the sender', () => {
    const outerType: ReplacerType<
      TypeContract<{ __outer: true; inner: unknown }, unknown, { inner: unknown }>,
      ClientReplacerContext
    > = {
      prefix: '!TestOuter:',
      detect: (v): v is { __outer: true; inner: unknown } => typeof v === 'object' && v !== null && '__outer' in v,
      replace: (v) => ({ metadata: { inner: v.inner }, close() {}, abort() {} }),
    }
    const replacer = createRequestReplacer(
      {
        registerFile: () => 0,
        createChannel: () => {
          throw new Error('unexpected')
        },
        sendStream: () => {
          throw new Error('unexpected')
        },
      },
      () => {},
      [outerType as ReplacerType<TypeContract, ClientReplacerContext>],
    )
    expect(() => stringify({ name: 'f', args: [{ __outer: true, inner: new Blob(['x']) }] }, { replacer })).toThrow(
      /cannot be nested inside another request type's metadata/,
    )
  })
})
