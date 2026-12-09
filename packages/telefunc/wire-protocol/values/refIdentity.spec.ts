import { assert, describe, expect, test, vi } from 'vitest'

import { stringify } from '@brillout/json-serializer/stringify'
import { createStreamingReplacer } from './server/response/registry.js'
import { ResponseValues } from './client/response/registry.js'
import * as streams from './client/streams.js'
import * as channels from './client/channels.js'
import * as broadcasts from './client/broadcasts.js'
import { ServerChannel } from '../channel/server/ServerChannel.js'
import { ServerBroadcast } from '../channel/server/ServerBroadcast.js'
import { wrapProxy } from '../../utils/wrapProxy.js'
import { isObjectOrFunction } from '../../utils/isObjectOrFunction.js'
import { serializeTelefunctionResult } from '../../node/server/runTelefunc/serializeTelefunctionResult.js'
import { parseHttpRequest } from '../../node/server/runTelefunc/parseHttpRequest.js'
import { createRequestContext } from '../../node/server/context/requestContext.js'
import { parseResponse } from './client/response/parse.js'
import { onAbort } from '../../client/remoteTelefunctionCall/onAbort.js'
import { Session } from '../channel/client/Session.js'
import { CallAbort } from '../../client/remoteTelefunctionCall/CallAbort.js'
import { STREAM_TRANSPORT } from '../constants.js'
import { config, getServerConfig } from '../../node/server/serverConfig.js'
import { Abort, type AbortError } from '../../shared/Abort.js'
import type {
  ClientReviverContext,
  ReplacerType,
  ReviverType,
  ServerReplacerContext,
  ServerReviverContext,
  StreamingMetadata,
  StreamingProducer,
  TypeContract,
} from './types.js'

const allFeatures = { streams, channels, broadcasts }

// ───────────────────────────────────────────────────────────────────────────
// Reference-identity-preserving serialization — bug classes targeted: duplicate
// replace() side effects (stub channels minted per occurrence, lifecycle
// registered per occurrence), duplicate revive() side effects (client objects
// minted per occurrence, N wire subscriptions for one server value), and
// over-deduplication (distinct values merged into one).
// ───────────────────────────────────────────────────────────────────────────

// ===== Registry-level harness =====
// Real registries, real stringify/parse, real ServerChannel/ServerBroadcast —
// contexts mirror serializeTelefunctionResult / reviveResponse minus transport.

type Lifecycle = { close: () => Promise<void> | void; abort: (abortError: AbortError) => void }

function createServerHarness(extensionTypes: ReplacerType<TypeContract, ServerReplacerContext>[] = []) {
  const registeredChannels: unknown[] = []
  const producers: { createProducer: () => StreamingProducer; index: number }[] = []
  const lifecycles: Lifecycle[] = []
  let nextIndex = 0
  const context: ServerReplacerContext = {
    createChannel(opts) {
      const channel = new ServerChannel(opts)
      context.registerChannel(channel)
      return channel as never
    },
    registerChannel(channel) {
      registeredChannels.push(channel)
    },
    sendStream(createProducer) {
      const index = nextIndex++
      producers.push({ createProducer, index })
      return { metadata: { __index: index }, close() {}, abort() {} }
    },
    validators: new Map(),
  }
  const replacer = createStreamingReplacer(
    () => context,
    (replaced) => lifecycles.push(replaced),
    extensionTypes,
  )
  function serialize(value: unknown): string {
    return stringify(value, { forbidReactElements: true, replacer })
  }
  return { serialize, registeredChannels, producers, lifecycles }
}

function createClientHarness(extensionTypes: ReviverType<TypeContract, ClientReviverContext>[] = []) {
  const mintedChannels: { channelId: string; ack?: boolean }[] = []
  const mintedBroadcasts: { channelId: string; key: string }[] = []
  const lifecycles: { value: unknown; close: () => Promise<void> | void; abort: (abortError: AbortError) => void }[] =
    []
  const context: ClientReviverContext = {
    createChannel(opts) {
      mintedChannels.push(opts)
      return { kind: 'client-channel', ...opts, close: async () => {}, abort: () => {} } as never
    },
    createBroadcast(opts) {
      mintedBroadcasts.push(opts)
      return { kind: 'client-broadcast', ...opts, close: async () => {}, abort: () => {} } as never
    },
    receiveStream() {
      throw new Error('registry-level harness does not stream')
    },
  }
  const parseBody = (body: string) =>
    new ResponseValues(body, extensionTypes, false).revive(
      context,
      (revived) => {
        lifecycles.push(revived)
        // Mirror reviveResponse: the value handed out (and cached) is the GC wrapper.
        assert(isObjectOrFunction(revived.value))
        return wrapProxy(revived.value)
      },
      allFeatures,
      () => {},
    )
  return { parseBody, mintedChannels, mintedBroadcasts, lifecycles }
}

// ===== Room / LocalParticipant extension types =====
// Shaped after the Room API prototype: replace() mints a fresh stub channel per
// call and attaches it to the live server object — exactly the side effect that
// must not run once per occurrence.

class TestServerRoom {
  readonly id: string
  readonly stubsAttached: unknown[] = []
  constructor(id: string) {
    this.id = id
  }
  _attachStub(stub: unknown) {
    this.stubsAttached.push(stub)
  }
}

class TestLocalParticipant {
  readonly id: string
  channelsMinted = 0
  constructor(id: string) {
    this.id = id
  }
}

type RoomContract = TypeContract<
  TestServerRoom,
  { kind: string; roomId: string },
  { channelId: string; roomId: string }
>
type ParticipantContract = TypeContract<
  TestLocalParticipant,
  { kind: string; participantId: string },
  { channelId: string; participantId: string }
>

function makeRoomExtension() {
  const counters = { serverClose: 0, serverAbort: 0, clientRevive: 0, clientClose: 0, clientAbort: 0 }
  const serverType: ReplacerType<RoomContract, ServerReplacerContext> = {
    prefix: '!TestRoom:',
    detect: (value): value is TestServerRoom => value instanceof TestServerRoom,
    replace(room, context) {
      const stub = context.createChannel()
      room._attachStub(stub)
      return {
        metadata: { channelId: (stub as { id: string }).id, roomId: room.id },
        close() {
          counters.serverClose++
        },
        abort() {
          counters.serverAbort++
        },
      }
    },
  }
  const clientType: ReviverType<RoomContract, ClientReviverContext> = {
    prefix: '!TestRoom:',
    revive(metadata) {
      counters.clientRevive++
      return {
        value: { kind: 'client-room', roomId: metadata.roomId },
        close() {
          counters.clientClose++
        },
        abort() {
          counters.clientAbort++
        },
      }
    },
  }
  return { serverType, clientType, counters }
}

function makeParticipantExtension() {
  const counters = { clientRevive: 0 }
  const serverType: ReplacerType<ParticipantContract, ServerReplacerContext> = {
    prefix: '!TestParticipant:',
    detect: (value): value is TestLocalParticipant => value instanceof TestLocalParticipant,
    replace(participant, context) {
      const channel = context.createChannel()
      participant.channelsMinted++
      return {
        metadata: { channelId: (channel as { id: string }).id, participantId: participant.id },
        close() {},
        abort() {},
      }
    },
  }
  const clientType: ReviverType<ParticipantContract, ClientReviverContext> = {
    prefix: '!TestParticipant:',
    revive(metadata) {
      counters.clientRevive++
      return {
        value: { kind: 'client-participant', participantId: metadata.participantId },
        close() {},
        abort() {},
      }
    },
  }
  return { serverType, clientType, counters }
}

// ───────────────────────────────────────────────────────────────────────────
// One payload — registry-level round-trips
// ───────────────────────────────────────────────────────────────────────────

describe('reference identity — duplicates in one payload', () => {
  test('Channel: N references serialize to one identity and revive to one object', () => {
    const server = createServerHarness()
    const channel = new ServerChannel()
    const body = server.serialize({ ch: channel, chDupe: channel, list: [channel, { deep: channel }] })

    // One registration, one lifecycle — not four.
    expect(server.registeredChannels).toEqual([channel])
    expect(server.lifecycles).toHaveLength(1)
    // One channelId on the wire, everywhere.
    expect(body.match(new RegExp(channel.id, 'g'))).toHaveLength(4)

    const client = createClientHarness()
    const parsed = client.parseBody(body) as {
      ch: unknown
      chDupe: unknown
      list: [unknown, { deep: unknown }]
    }
    expect(client.mintedChannels).toHaveLength(1)
    expect(client.mintedChannels[0]!.channelId).toBe(channel.id)
    expect(client.lifecycles).toHaveLength(1)
    expect(parsed.ch).toBe(parsed.chDupe)
    expect(parsed.ch).toBe(parsed.list[0])
    expect(parsed.ch).toBe(parsed.list[1].deep)
  })

  test('Broadcast: duplicated references mint one client broadcast', () => {
    const server = createServerHarness()
    const broadcast = new ServerBroadcast({ key: 'room:identity' })
    const body = server.serialize({ room: broadcast, roomDupe: broadcast, roomDupe2: broadcast })

    expect(server.registeredChannels).toEqual([broadcast])
    expect(server.lifecycles).toHaveLength(1)

    const client = createClientHarness()
    const parsed = client.parseBody(body) as { room: unknown; roomDupe: unknown; roomDupe2: unknown }
    expect(client.mintedBroadcasts).toHaveLength(1)
    expect(parsed.room).toBe(parsed.roomDupe)
    expect(parsed.room).toBe(parsed.roomDupe2)
  })

  test('Room (extension): one stub channel minted, one _attachStub, one client room', () => {
    const { serverType, clientType, counters } = makeRoomExtension()
    const server = createServerHarness([serverType as ReplacerType<TypeContract, ServerReplacerContext>])
    const room = new TestServerRoom('lobby')
    const body = server.serialize({ room, roomDupe: room, roomDupe2: room })

    // The repro: three occurrences used to mint three stub channels.
    expect(room.stubsAttached).toHaveLength(1)
    expect(server.registeredChannels).toHaveLength(1)
    expect(server.lifecycles).toHaveLength(1)

    const client = createClientHarness([clientType as ReviverType<TypeContract, ClientReviverContext>])
    const parsed = client.parseBody(body) as { room: unknown; roomDupe: unknown; roomDupe2: unknown }
    expect(counters.clientRevive).toBe(1)
    expect(parsed.room).toBe(parsed.roomDupe)
    expect(parsed.room).toBe(parsed.roomDupe2)
    expect((parsed.room as { roomId: string }).roomId).toBe('lobby')
  })

  test('LocalParticipant (extension): duplicated references mint one channel', () => {
    const { serverType, clientType, counters } = makeParticipantExtension()
    const server = createServerHarness([serverType as ReplacerType<TypeContract, ServerReplacerContext>])
    const participant = new TestLocalParticipant('me')
    const body = server.serialize({ me: participant, self: participant })

    expect(participant.channelsMinted).toBe(1)
    expect(server.registeredChannels).toHaveLength(1)

    const client = createClientHarness([clientType as ReviverType<TypeContract, ClientReviverContext>])
    const parsed = client.parseBody(body) as { me: unknown; self: unknown }
    expect(counters.clientRevive).toBe(1)
    expect(parsed.me).toBe(parsed.self)
  })

  test('Function: duplicated references share one channel and one client wrapper', () => {
    const server = createServerHarness()
    const fn = (x: number) => x * 2
    const body = server.serialize({ fn, fnDupe: fn })

    expect(server.registeredChannels).toHaveLength(1)

    const client = createClientHarness()
    const parsed = client.parseBody(body) as { fn: unknown; fnDupe: unknown }
    expect(client.mintedChannels).toHaveLength(1)
    expect(typeof parsed.fn).toBe('function')
    expect(parsed.fn).toBe(parsed.fnDupe)
  })

  test('streamed values: duplicated references register one producer', () => {
    const server = createServerHarness()
    const gen = (async function* () {
      yield 1
    })()
    const body = server.serialize({ gen, genDupe: gen })
    expect(server.producers).toHaveLength(1)

    // Both keys carry the same __index.
    const parsed = JSON.parse(body) as { gen: string; genDupe: string }
    expect(parsed.gen).toBe(parsed.genDupe)
  })

  test('distinct values of the same type stay distinct', () => {
    const server = createServerHarness()
    const a = new ServerChannel()
    const b = new ServerChannel()
    const body = server.serialize({ a, b })

    expect(server.registeredChannels).toEqual([a, b])
    expect(server.lifecycles).toHaveLength(2)

    const client = createClientHarness()
    const parsed = client.parseBody(body) as { a: unknown; b: unknown }
    expect(client.mintedChannels).toHaveLength(2)
    expect(parsed.a).not.toBe(parsed.b)
  })

  test('close/abort lifecycle registers once per identity — closing closes once', async () => {
    const { serverType, clientType, counters } = makeRoomExtension()
    const server = createServerHarness([serverType as ReplacerType<TypeContract, ServerReplacerContext>])
    const room = new TestServerRoom('lifecycle')
    const body = server.serialize({ room, roomDupe: room })

    expect(server.lifecycles).toHaveLength(1)
    for (const { close } of server.lifecycles) await close()
    for (const { abort } of server.lifecycles) abort({ abortValue: undefined } as AbortError)
    expect(counters.serverClose).toBe(1)
    expect(counters.serverAbort).toBe(1)

    const client = createClientHarness([clientType as ReviverType<TypeContract, ClientReviverContext>])
    client.parseBody(body)
    expect(client.lifecycles).toHaveLength(1)
    for (const { close } of client.lifecycles) await close()
    for (const { abort } of client.lifecycles) abort({ abortValue: undefined } as AbortError)
    expect(counters.clientClose).toBe(1)
    expect(counters.clientAbort).toBe(1)
  })

  test('metadata with JSON-escaped characters keeps identity across occurrences', () => {
    const { serverType, clientType } = makeRoomExtension()
    const server = createServerHarness([serverType as ReplacerType<TypeContract, ServerReplacerContext>])
    // '<' and '/' trigger the serializer's HTML-safety escaping; '"' exercises JSON escapes.
    const room = new TestServerRoom('a/b<c>"d"')
    const body = server.serialize({ room, roomDupe: room })

    const client = createClientHarness([clientType as ReviverType<TypeContract, ClientReviverContext>])
    const parsed = client.parseBody(body) as { room: { roomId: string }; roomDupe: unknown }
    expect(parsed.room).toBe(parsed.roomDupe)
    expect(parsed.room.roomId).toBe('a/b<c>"d"')
  })

  test('two distinct values with identical metadata fail loudly (identity contract)', () => {
    const constantMetadataType: ReplacerType<
      TypeContract<TestServerRoom, unknown, { constant: true }>,
      ServerReplacerContext
    > = {
      prefix: '!TestConstant:',
      detect: (value): value is TestServerRoom => value instanceof TestServerRoom,
      replace() {
        return { metadata: { constant: true }, close() {}, abort() {} }
      },
    }
    const server = createServerHarness([constantMetadataType as ReplacerType<TypeContract, ServerReplacerContext>])
    const a = new TestServerRoom('a')
    const b = new TestServerRoom('b')
    // Same reference: deduplicated, no complaint.
    expect(() => server.serialize({ a, aDupe: a })).not.toThrow()
    // Distinct references, identical wire strings: the client could not tell them apart.
    expect(() => server.serialize({ a, b })).toThrow(/same wire representation/)
  })

  test('primitive special values bypass identity (no reference to preserve)', () => {
    const SENTINEL = 'telefunc-spec-sentinel'
    let replaceCalls = 0
    const primitiveType: ReplacerType<TypeContract<string, unknown, { n: number }>, ServerReplacerContext> = {
      prefix: '!TestPrimitive:',
      detect: (value): value is string => value === SENTINEL,
      replace() {
        replaceCalls++
        return { metadata: { n: replaceCalls }, close() {}, abort() {} }
      },
    }
    const server = createServerHarness([primitiveType as ReplacerType<TypeContract, ServerReplacerContext>])
    const body = server.serialize({ a: SENTINEL, b: SENTINEL })
    // Two occurrences, two replace() calls — primitives are value-semantic.
    expect(replaceCalls).toBe(2)

    let reviveCalls = 0
    const primitiveReviver: ReviverType<TypeContract<string, unknown, { n: number }>, ClientReviverContext> = {
      prefix: '!TestPrimitive:',
      revive(metadata) {
        reviveCalls++
        return { value: { n: metadata.n }, close() {}, abort() {} }
      },
    }
    const client = createClientHarness([primitiveReviver as ReviverType<TypeContract, ClientReviverContext>])
    const parsed = client.parseBody(body) as { a: { n: number }; b: { n: number } }
    // Distinct metadata → distinct wire strings → distinct revivals.
    expect(reviveCalls).toBe(2)
    expect(parsed.a).not.toBe(parsed.b)
  })
})

// ───────────────────────────────────────────────────────────────────────────
// Full pipeline
// (serializeTelefunctionResult → inline binary body → parseResponse)
// ───────────────────────────────────────────────────────────────────────────

async function roundTrip(
  telefunctionReturn: unknown,
  opts: {
    serverExtensions?: ReplacerType<TypeContract, ServerReplacerContext>[]
    clientExtensions?: ReviverType<TypeContract, ClientReviverContext>[]
    abortController?: AbortController
    onResponse?: (response: Response) => void
  } = {},
) {
  const extensionName = `ref-identity-spec-${nextExtensionId++}`
  if (opts.serverExtensions) {
    config.extensions.push({ name: extensionName, responseTypes: opts.serverExtensions })
  }
  try {
    const requestContext = createRequestContext(new Request('http://localhost/_telefunc', { method: 'POST' }))
    const result = serializeTelefunctionResult({
      telefunctionReturn,
      telefunctionName: 'testFn',
      telefuncFilePath: '/pages/spec/ref-identity.telefunc.ts',
      telefunctionAborted: false,
      context: {},
      requestContext,
      streamTransport: STREAM_TRANSPORT.BINARY_INLINE,
      useNodeStream: false,
      serverConfig: {
        log: { shieldErrors: { dev: false, prod: false } },
      },
    })
    const response =
      result.type === 'text'
        ? new Response(result.body)
        : new Response(result.body as ReadableStream<Uint8Array<ArrayBuffer>>, {
            headers: { 'content-type': 'application/octet-stream' },
          })
    opts.onResponse?.(response)
    const id = { telefunctionName: 'testFn', telefuncFilePath: '/pages/spec/ref-identity.telefunc.ts' }
    const abort = new CallAbort(id, opts.abortController?.signal)
    const parsed = (await parseResponse(
      response,
      {
        ...id,
        abort,
        requestCloseHandlers: [],
        extensionResponseTypes: opts.clientExtensions ?? [],
      },
      {
        transports: ['sse'],
        fetchImpl: globalThis.fetch,
        session: new Session({ url: 'http://localhost/_telefunc', perCall: false }),
      },
    )) as { ret: unknown }
    return { ret: parsed.ret, abortController: abort.controller, response }
  } finally {
    const index = config.extensions.findIndex((extension) => extension.name === extensionName)
    if (index >= 0) config.extensions.splice(index, 1)
  }
}

let nextExtensionId = 0

async function collect<T>(gen: AsyncGenerator<T>): Promise<T[]> {
  const out: T[] = []
  for await (const chunk of gen) out.push(chunk)
  return out
}

describe('reference identity — full pipeline', () => {
  test('duplicated async generator: one producer, one client object, chunks delivered once', async () => {
    const gen = (async function* () {
      yield 1
      yield 2
      yield 3
    })()
    const { ret } = await roundTrip({ gen, genDupe: gen })
    const retTyped = ret as { gen: AsyncGenerator<number>; genDupe: AsyncGenerator<number> }

    expect(retTyped.gen).toBe(retTyped.genDupe)
    // One consumer sees every chunk — duplicated producers used to steal chunks
    // from one another (each occurrence pulled the same underlying generator).
    expect(await collect(retTyped.gen)).toEqual([1, 2, 3])
  })

  test('duplicated ReadableStream: previously crashed with a locked-stream error', async () => {
    const payload = new TextEncoder().encode('stream-bytes')
    const stream = new ReadableStream<Uint8Array<ArrayBuffer>>({
      start(controller) {
        controller.enqueue(payload as Uint8Array<ArrayBuffer>)
        controller.close()
      },
    })
    // Before identity dedup this threw synchronously: the second occurrence's
    // producer called stream.getReader() on an already-locked stream.
    const { ret } = await roundTrip({ stream, streamDupe: stream })
    const retTyped = ret as { stream: ReadableStream<Uint8Array>; streamDupe: ReadableStream<Uint8Array> }

    expect(retTyped.stream).toBe(retTyped.streamDupe)
    const reader = retTyped.stream.getReader()
    const chunks: number[] = []
    while (true) {
      const { done, value } = await reader.read()
      if (done) break
      chunks.push(...value)
    }
    expect(new TextDecoder().decode(new Uint8Array(chunks))).toBe('stream-bytes')
  })

  test('duplicated promise: one resolution frame, same client promise', async () => {
    const promise = Promise.resolve({ answer: 42 })
    const { ret } = await roundTrip({ p: promise, pDupe: promise })
    const retTyped = ret as { p: Promise<{ answer: number }>; pDupe: Promise<{ answer: number }> }

    expect(retTyped.p).toBe(retTyped.pDupe)
    expect(await retTyped.p).toEqual({ answer: 42 })
  })

  test('duplicated File: one byte stream, same client File in every container', async () => {
    const file = new File(['file-contents'], 'notes.txt', { type: 'text/plain', lastModified: 1234567890 })
    const { ret } = await roundTrip({
      file,
      inArray: [file],
      inMapKey: new Map([[file, 'k']]),
      inMapValue: new Map([['k', file]]),
      inSet: new Set([file]),
    })
    const retTyped = ret as {
      file: File
      inArray: File[]
      inMapKey: Map<File, string>
      inMapValue: Map<string, File>
      inSet: Set<File>
    }

    expect(retTyped.file).toBeInstanceOf(File)
    expect(retTyped.inArray[0]).toBe(retTyped.file)
    expect([...retTyped.inMapKey.keys()][0]).toBe(retTyped.file)
    expect(retTyped.inMapValue.get('k')).toBe(retTyped.file)
    expect([...retTyped.inSet][0]).toBe(retTyped.file)
    expect(retTyped.file.name).toBe('notes.txt')
    expect(await retTyped.file.text()).toBe('file-contents')
  })

  test.each(['after', 'before'] as const)(
    "a File returned %s an extension value whose metadata holds it reaches the extension's reviver as the app's File",
    async (order) => {
      class Photo {
        constructor(readonly file: File) {}
      }
      type PhotoContract = TypeContract<Photo, Photo, { file: File }>
      const serverType: ReplacerType<PhotoContract, ServerReplacerContext> = {
        prefix: '!TestPhoto:',
        detect: (value): value is Photo => value instanceof Photo,
        replace: (photo) => ({ metadata: { file: photo.file }, close() {}, abort() {} }),
      }
      const clientType: ReviverType<PhotoContract, ClientReviverContext> = {
        prefix: '!TestPhoto:',
        revive: ({ file }) => ({ value: new Photo(file), close() {}, abort() {} }),
      }
      const file = new File(['avatar'], 'cat.txt')
      const photo = new Photo(file)
      const { ret, response } = await roundTrip(
        // The serializer tags the File where it first meets it: inside the extension's metadata, or in the app's value.
        order === 'after' ? { photo, file } : { file, photo },
        {
          serverExtensions: [serverType as ReplacerType<TypeContract, ServerReplacerContext>],
          clientExtensions: [clientType as ReviverType<TypeContract, ClientReviverContext>],
        },
      )
      const retTyped = ret as { photo: Photo; file: File }

      expect(retTyped.file).toBeInstanceOf(File)
      expect(retTyped.photo.file).toBe(retTyped.file)
      expect(await retTyped.photo.file.text()).toBe('avatar')
      // The File ended before the values were handed out: nothing is left to read.
      expect(response.body?.locked).toBe(false)
    },
  )

  test('abort reaches a duplicated value exactly once', async () => {
    const { serverType, clientType, counters } = makeRoomExtension()
    const room = new TestServerRoom('abort-once')
    const { ret, abortController } = await roundTrip(
      { room, roomDupe: room },
      {
        serverExtensions: [serverType as ReplacerType<TypeContract, ServerReplacerContext>],
        clientExtensions: [clientType as ReviverType<TypeContract, ClientReviverContext>],
      },
    )
    const retTyped = ret as { room: unknown; roomDupe: unknown }
    expect(retTyped.room).toBe(retTyped.roomDupe)

    abortController.abort()
    expect(counters.clientAbort).toBe(1)
  })
})

// ───────────────────────────────────────────────────────────────────────────
// Late extension-type registration
// Extension wire types registered while the target telefunc module loads (i.e.
// after request routing, before args are revived / the result is serialized)
// must be visible to that same request — request types are read at resolve time
// and response types at serialize time, not snapshotted at request start.
// ───────────────────────────────────────────────────────────────────────────

describe('extension wire types registered while a telefunc module loads', () => {
  const EXTENSION_NAME = 'late-extension-types-spec'
  const REQUEST_PREFIX = '!LateRequestSpec:'
  const RESPONSE_PREFIX = '!LateResponseSpec:'

  const requestReviver: ReviverType<
    TypeContract<unknown, { revived: string }, { mark: string }>,
    ServerReviverContext
  > = {
    prefix: REQUEST_PREFIX,
    revive(metadata) {
      return { value: { revived: metadata.mark }, close() {}, abort() {} }
    },
  }

  const responseReplacer: ReplacerType<
    TypeContract<{ __lateResponse: true; mark: string }, unknown, { mark: string }>,
    ServerReplacerContext
  > = {
    prefix: RESPONSE_PREFIX,
    detect(value): value is { __lateResponse: true; mark: string } {
      return typeof value === 'object' && value !== null && '__lateResponse' in value
    },
    replace(value) {
      return { metadata: { mark: value.mark }, close() {}, abort() {} }
    },
  }

  function registerExtension() {
    config.extensions.push({
      name: EXTENSION_NAME,
      requestTypes: [requestReviver as ReviverType<TypeContract, ServerReviverContext>],
      responseTypes: [responseReplacer as ReplacerType<TypeContract, ServerReplacerContext>],
    })
  }

  function unregisterExtension() {
    const index = config.extensions.findIndex((extension) => extension.name === EXTENSION_NAME)
    if (index >= 0) config.extensions.splice(index, 1)
  }

  test('transforms request values with requestTypes registered after routing', async () => {
    const marker = { __lateRequest: true, mark: 'request-mark' }
    const ordinaryPrefixedString = `${REQUEST_PREFIX}ordinary-string`
    const date = new Date('2026-07-23T00:00:00.000Z')
    const body = stringify(
      {
        file: '/spec/Late.telefunc.ts',
        name: 'onLate',
        args: [marker, ordinaryPrefixedString, date],
      },
      {
        replacer(_key, value, serializer) {
          if (value !== marker) return undefined
          return {
            replacement: REQUEST_PREFIX + serializer({ mark: marker.mark }),
            resolved: true,
          }
        },
      },
    )
    const request = new Request('http://localhost/_telefunc', {
      method: 'POST',
      body,
      headers: { 'x-telefunc-request': 'txt' },
    })
    const requestContext = createRequestContext(request)

    const parsed = await parseHttpRequest({
      request,
      clientGone: request.signal,
      requestContext,
      logMalformedRequests: false,
      serverConfig: getServerConfig(),
    })
    expect(parsed.isMalformedRequest).toBe(false)
    if (parsed.isMalformedRequest || parsed.isSseRequest) throw new Error('expected a telefunction request')

    // Registration happens after routing/parse — exactly the window the target module loads in.
    registerExtension()
    try {
      const resolved = parsed.resolveRequest((() => undefined) as never)
      expect(resolved.isMalformedRequest).toBe(false)
      if (resolved.isMalformedRequest) throw new Error('expected a resolved request')

      expect(resolved.telefunctionArgs[0]).toEqual({ revived: 'request-mark' })
      expect(resolved.telefunctionArgs[1]).toBe(ordinaryPrefixedString)
      expect(resolved.telefunctionArgs[2]).toEqual(date)
    } finally {
      unregisterExtension()
    }
  })

  test('serializes response values with responseTypes registered after the request config snapshot', () => {
    const requestStartConfig = getServerConfig()
    registerExtension()
    try {
      const requestContext = createRequestContext(new Request('http://localhost/_telefunc', { method: 'POST' }))

      const result = serializeTelefunctionResult({
        telefunctionReturn: { __lateResponse: true, mark: 'response-mark' },
        telefunctionName: 'onLate',
        telefuncFilePath: '/spec/Late.telefunc.ts',
        telefunctionAborted: false,
        context: {},
        requestContext,
        streamTransport: STREAM_TRANSPORT.BINARY_INLINE,
        useNodeStream: false,
        serverConfig: requestStartConfig,
      })

      expect(result.type).toBe('text')
      if (result.type !== 'text') throw new Error('expected a text response')
      expect(result.body).toContain(RESPONSE_PREFIX)
    } finally {
      unregisterExtension()
    }
  })
})

describe('an extension whose metadata holds a File', () => {
  class Photo {
    constructor(
      readonly file: unknown,
      readonly id = 'photo',
    ) {}
  }
  type PhotoMetadata = { file: unknown; id: string; stream?: StreamingMetadata }
  type PhotoContract = TypeContract<Photo, unknown, PhotoMetadata>

  function photoExtension(
    revive: ReviverType<PhotoContract, ClientReviverContext>['revive'],
    replace: ReplacerType<PhotoContract, ServerReplacerContext>['replace'] = (photo) => ({
      metadata: { file: photo.file, id: photo.id },
      close() {},
      abort() {},
    }),
  ) {
    const detect = (value: unknown): value is Photo => value instanceof Photo
    return {
      serverExtensions: [
        { prefix: '!TestPhoto:', detect, replace } as ReplacerType<TypeContract, ServerReplacerContext>,
      ],
      clientExtensions: [{ prefix: '!TestPhoto:', revive } as ReviverType<TypeContract, ClientReviverContext>],
    }
  }

  /** Revives a Photo, recording which ones were revived and closed; the one with id `throw` fails. */
  function recordingPhotoExtension() {
    const revived: string[] = []
    const closed: string[] = []
    const extension = photoExtension(({ file, id }) => {
      if (id === 'throw') throw new Error('photo reviver failed')
      revived.push(id)
      return { value: new Photo(file, id), close: () => void closed.push(id), abort() {} }
    })
    return { revived, closed, extension }
  }

  const file = new File(['avatar'], 'cat.txt')

  test('its own stream, still sending once the File is downloaded, delivers its bytes', async () => {
    const extension = photoExtension(
      (metadata, context) => {
        assert(metadata.stream)
        const source = context.receiveStream(metadata.stream)
        return { value: source, close: source.cancel, abort: source.abort }
      },
      (photo, context) => {
        let sent = false
        const wire = context.sendStream(() => ({
          async next() {
            await new Promise((resolve) => setTimeout(resolve, 50))
            if (sent) return { done: true, value: undefined }
            sent = true
            return { done: false, value: Uint8Array.of(42) }
          },
          cancel() {},
        }))
        return { ...wire, metadata: { file: photo.file, id: photo.id, stream: wire.metadata } }
      },
    )
    const { ret } = await roundTrip({ photo: new Photo(file) }, extension)

    expect([...(await (ret as { photo: { bytes(): Promise<Uint8Array> } }).photo.bytes())]).toEqual([42])
  })

  test('a Promise its reviver returns reaches the app as that Promise, settled or not', async () => {
    const extension = photoExtension(({ id }) => {
      const rejected = Promise.reject(new Error('decode failed'))
      rejected.catch(() => {})
      const value = { resolved: Promise.resolve('decoded'), pending: new Promise(() => {}), rejected }[id]
      return { value, close() {}, abort() {} }
    })
    const { ret } = await roundTrip(
      {
        resolved: new Photo(file, 'resolved'),
        pending: new Photo(file, 'pending'),
        rejected: new Photo(file, 'rejected'),
      },
      extension,
    )
    const retTyped = ret as Record<'resolved' | 'pending' | 'rejected', Promise<unknown>>

    expect(typeof retTyped.resolved.then).toBe('function')
    expect(typeof retTyped.pending.then).toBe('function')
    expect(await retTyped.resolved).toBe('decoded')
    await expect(retTyped.rejected).rejects.toThrow('decode failed')
  })

  test('a sibling reviver that throws fails the call alone, with no unhandled rejection', async () => {
    const { closed, extension } = recordingPhotoExtension()
    const unhandled: unknown[] = []
    const onUnhandled = (reason: unknown) => void unhandled.push(reason)
    process.on('unhandledRejection', onUnhandled)
    try {
      await expect(
        roundTrip({ live: new Photo(1, 'live'), photo: new Photo(file), sibling: new Photo(2, 'throw') }, extension),
      ).rejects.toThrow('photo reviver failed')
      await new Promise((resolve) => setTimeout(resolve, 10))
    } finally {
      process.off('unhandledRejection', onUnhandled)
    }

    expect(closed).toEqual(['live'])
    expect(unhandled).toEqual([])
  })

  test('a reviver that throws fails the call while a sibling File still downloads, and cancels that download', async () => {
    const { extension } = recordingPhotoExtension()
    let cancellations = 0
    class StalledFile extends File {
      stream() {
        return new ReadableStream<Uint8Array<ArrayBuffer>>({ cancel: () => void cancellations++ })
      }
    }
    let response: Response | undefined
    const unhandled: unknown[] = []
    const onUnhandled = (reason: unknown) => void unhandled.push(reason)
    process.on('unhandledRejection', onUnhandled)
    try {
      await expect(
        roundTrip(
          { checked: new Photo(file, 'throw'), other: new StalledFile(['q'], 'other.txt') },
          { ...extension, onResponse: (r) => (response = r) },
        ),
      ).rejects.toThrow('photo reviver failed')
      await new Promise((resolve) => setTimeout(resolve, 10))
    } finally {
      process.off('unhandledRejection', onUnhandled)
    }

    expect(cancellations).toBe(1)
    expect(response?.body?.locked).toBe(false)
    expect(unhandled).toEqual([])
  })

  test.each([false, true])(
    'a File named by an extension value that holds a Blob reaches the app as that File (inside a Photo: %s)',
    async (inPhoto) => {
      const assetId = '8c58418a-f559-4ca5-a5e4-3c36ae19ae2c'
      type AssetContract = TypeContract<string, unknown, { parts: string[]; thumbnail: Blob }>
      const assetServer: ReplacerType<AssetContract, ServerReplacerContext> = {
        prefix: '!TestAsset:',
        detect: (value): value is string => value === assetId,
        replace: (id) => ({
          metadata: { parts: id.split('-'), thumbnail: new Blob(['icon']) },
          close() {},
          abort() {},
        }),
      }
      const assetClient: ReviverType<AssetContract, ClientReviverContext> = {
        prefix: '!TestAsset:',
        revive: ({ parts, thumbnail }) => ({
          value: { thumbnail, toString: () => parts.join('-') },
          close() {},
          abort() {},
        }),
      }
      const { extension } = recordingPhotoExtension()
      const named = new File(['payload'], assetId)
      const { ret } = await roundTrip(inPhoto ? { file: named, photo: new Photo(named, 'parent') } : { file: named }, {
        serverExtensions: [
          ...extension.serverExtensions,
          assetServer as ReplacerType<TypeContract, ServerReplacerContext>,
        ],
        clientExtensions: [
          ...extension.clientExtensions,
          assetClient as ReviverType<TypeContract, ClientReviverContext>,
        ],
      })
      const retTyped = ret as { file: File; photo?: Photo }

      expect(retTyped.file).toBeInstanceOf(File)
      expect(retTyped.file.name).toBe(assetId)
      expect(await retTyped.file.text()).toBe('payload')
      expect(retTyped.photo?.file).toBe(inPhoto ? retTyped.file : undefined)
    },
  )

  test('each of 1,024 Files is awaited once, its Photo reviving with it', async () => {
    const { revived, extension } = recordingPhotoExtension()
    const photos = Array.from({ length: 1024 }, (_, i) => new Photo(new File([`bytes ${i}`], `${i}.txt`), `${i}`))
    const { then } = Promise.prototype
    let subscriptions = 0
    Promise.prototype.then = function (this: Promise<unknown>, ...args) {
      subscriptions++
      return then.apply(this, args)
    } as typeof then
    let ret: unknown
    try {
      ;({ ret } = await roundTrip(photos, extension))
    } finally {
      Promise.prototype.then = then
    }

    const last = (ret as Photo[])[1023]
    assert(last?.file instanceof File)
    expect(await last.file.text()).toBe('bytes 1023')
    expect(revived).toHaveLength(1024)
    expect(subscriptions).toBeLessThan(10 * 1024)
  })

  test('once a reviver throws, every value revived for the call is closed, nested ones included', async () => {
    const { revived, closed, extension } = recordingPhotoExtension()
    const nested = new Photo(new Photo(new Photo(file, 'photo'), 'album'), 'gallery')
    await expect(roundTrip({ nested, fails: new Photo(file, 'throw') }, extension)).rejects.toThrow(
      'photo reviver failed',
    )
    await new Promise((resolve) => setTimeout(resolve, 10))

    expect(revived).toEqual(['photo', 'album', 'gallery'])
    expect(closed).toEqual(revived)
  })

  test('an abort while the values revive rejects the call, tells onAbort() once and closes every value', async () => {
    // onAbort() listens only in a browser.
    vi.stubGlobal('window', { scrollY: 0 })
    const told: unknown[] = []
    onAbort((err) => told.push(err))
    const abortController = new AbortController()
    const revived: string[] = []
    const closed: string[] = []
    const extension = photoExtension(({ file, id }) => {
      revived.push(id)
      if (id === 'portrait') queueMicrotask(() => abortController.abort())
      return { value: new Photo(file, id), close: () => void closed.push(id), abort() {} }
    })
    const photo = new Photo(file, 'portrait')
    let rejected: unknown
    try {
      await roundTrip({ outer: new Photo(photo, 'outer'), photo, file }, { ...extension, abortController })
    } catch (err) {
      rejected = err
    } finally {
      vi.unstubAllGlobals()
    }

    expect(rejected).toBeInstanceOf(Abort)
    expect(told).toEqual([rejected])
    expect(revived).toContain('portrait')
    expect(closed).toEqual(revived)
  })
})
