import { afterEach, describe, expect, test, vi } from 'vitest'
import { promiseReplacer } from './server/response/promise.js'
import { fileReplacer } from './server/response/file.js'
import { ChannelStreamSource } from './ChannelStreamSource.js'
import { PUMP_TAG } from './sendChunks.js'
import { LazyBlob, LazyFile } from './LazyFile.js'
import { download, getFileDownloadInternal } from './download.js'
import { FileDownload } from './client/response/DownloadClasses.js'
import type { ChannelBase } from '../channel/channel.js'
import type { ClientReplacerContext, ReplacerType, StreamSource } from './types.js'
import { serializeTelefunctionArguments } from '../../client/remoteTelefunctionCall/serializeTelefunctionArguments.js'
import { ClientChannel } from '../channel/client/ClientChannel.js'
import { MAX_CHANNELS_PER_CONNECTION, STREAM_TRANSPORT, type StreamTransport } from '../constants.js'
import { parseHttpRequest } from '../../node/server/runTelefunc/parseHttpRequest.js'
import { serializeTelefunctionResult } from '../../node/server/runTelefunc/serializeTelefunctionResult.js'
import { createRequestContext } from '../../node/server/context/requestContext.js'
import { getServerConfig } from '../../node/server/serverConfig.js'
import { parseResponse } from './client/response/parse.js'
import { getGcRegistry } from '../../utils/GcRegistry.js'
import { remoteTelefunctionCall } from '../../client/remoteTelefunctionCall.js'
import { withContext } from '../../client/withContext.js'
import { Abort } from '../../shared/Abort.js'

const hasGc = typeof (globalThis as { gc?: () => void }).gc === 'function'

test('a returned Promise that rejects before its first pull rejects that pull, unhandled never', async () => {
  const unhandled: unknown[] = []
  const onUnhandled = (reason: unknown) => unhandled.push(reason)
  process.on('unhandledRejection', onUnhandled)
  try {
    const error = new Error('rejected early')
    const producer = promiseReplacer.createProducer(Promise.reject(error))
    await new Promise((resolve) => setTimeout(resolve, 10))
    expect(unhandled).toEqual([])
    await expect(producer.next()).rejects.toBe(error)
  } finally {
    process.off('unhandledRejection', onUnhandled)
  }
})

test('a returned thenable runs once', async () => {
  let runs = 0
  const lazy = { then: (resolve: (value: number) => void) => resolve(++runs) }
  const producer = promiseReplacer.createProducer(lazy as unknown as Promise<number>)
  const { value } = await producer.next()
  expect(runs).toBe(1)
  expect(value).toEqual(new TextEncoder().encode('1'))
})

describe('a cancelled channel stream', () => {
  const sourceOf = () => {
    let deliver: (frame: Uint8Array) => unknown = () => {}
    const channel = {
      listenBinary(callback: (frame: Uint8Array) => unknown) {
        deliver = callback
      },
      onClose() {},
      close() {},
    } as unknown as ChannelBase
    return { source: new ChannelStreamSource(channel), deliver: () => deliver(new Uint8Array([PUMP_TAG.DATA, 1])) }
  }

  test('lets go of what it queued and of what comes after', async () => {
    const { source, deliver } = sourceOf()
    const consumed = [deliver(), deliver()]
    source.cancel()
    await Promise.all(consumed)
    expect(deliver()).toBe(undefined)
    expect(await source.readNextChunk()).toBe(null)
  })

  test('ends the read waiting on it', async () => {
    const { source } = sourceOf()
    const read = source.readNextChunk()
    source.cancel()
    expect(await read).toBe(null)
  })
})

describe('a slice of a streaming Blob', () => {
  const blobOf = (chunks: number[][]) =>
    new LazyBlob(
      chunks.flat().length,
      '',
      () =>
        new ReadableStream({
          start(controller) {
            for (const chunk of chunks) controller.enqueue(new Uint8Array(chunk))
            controller.close()
          },
        }),
    )

  test('reads past the chunks before it', async () => {
    const slice = blobOf([[1, 2], [3, 4], [5]]).slice(2, 4)
    const bytes = await Promise.race([
      slice.bytes(),
      new Promise((resolve) => setTimeout(() => resolve('stalled'), 100)),
    ])
    expect(bytes).toEqual(new Uint8Array([3, 4]))
  })

  test('reads none of its parent where empty', async () => {
    const blob = blobOf([[1, 2]])
    expect(await blob.slice(1, 1).bytes()).toEqual(new Uint8Array([]))
    expect(await blob.bytes()).toEqual(new Uint8Array([1, 2]))
  })
})

test('a File the call was passed goes back as itself, and as a download with its name', () => {
  const uploaded = new LazyFile(1, 'text/plain', 'a.txt', 1234, () => new ReadableStream())
  expect(fileReplacer.detect(uploaded)).toBe(true)
  expect(getFileDownloadInternal(download(uploaded))).toMatchObject({ name: 'a.txt', lastModified: 1234 })
})

describe('a download whose save picker the user dismissed', () => {
  afterEach(() => {
    delete (globalThis as { window?: unknown }).window
  })

  test('can be saved again', async () => {
    const dismissed = new Error('The user aborted a request.')
    ;(globalThis as { window?: unknown }).window = { showSaveFilePicker: () => Promise.reject(dismissed) }
    const bytes = new Uint8Array([1, 2, 3])
    const source = { bytes: async () => bytes, stream: () => new Response(bytes).body } as unknown as StreamSource
    const dl = new FileDownload({ name: 'a.txt', type: 'text/plain', lastModified: 0, size: 3, __index: 0 }, source)
    await expect(dl.saveToDisk()).rejects.toBe(dismissed)
    expect(new Uint8Array(await (await dl.saveToMemory()).arrayBuffer())).toEqual(bytes)
  })
})

describe('a stream argument on a connection', () => {
  afterEach(() => {
    vi.unstubAllGlobals()
    vi.restoreAllMocks()
  })

  /** A connection of a server that never answers, holding `channels` channels. */
  function connectionOf(channels: number) {
    vi.stubGlobal('fetch', () => new Promise<never>(() => {}))
    const connectionKey = crypto.randomUUID()
    const connection = { telefuncUrl: 'http://test.local/_telefunc', transports: ['sse' as const], connectionKey }
    for (let i = 0; i < channels; i++) new ClientChannel({ channelId: crypto.randomUUID(), connection })
    const call = (
      args: unknown[],
      key = connectionKey,
      abortController = new AbortController(),
      extensionRequestTypes: ReplacerType<any, ClientReplacerContext>[] = [],
    ) =>
      serializeTelefunctionArguments(
        {
          telefuncFilePath: '/pages/spec/upload.telefunc.ts',
          telefunctionName: 'upload',
          channel: { transports: ['sse'] },
          abortController,
          extensionRequestTypes,
          connectionKey: key,
          telefuncUrl: 'http://test.local/_telefunc',
        },
        args,
      )
    const openChannel = () => new ClientChannel({ channelId: crypto.randomUUID(), connection })
    return { call, openChannel, connectionKey }
  }

  /** A stream whose first chunk is `[byte]`, counting the cancels its source gets. */
  function sourceOf(byte: number) {
    const source = {
      cancels: 0,
      stream: new ReadableStream<Uint8Array>({
        start(controller) {
          controller.enqueue(new Uint8Array([byte]))
        },
        cancel() {
          source.cancels++
        },
      }),
    }
    return source
  }

  const firstChunk = async (stream: ReadableStream<Uint8Array>) => (await stream.getReader().read()).value

  test('that has no room for its channel leaves the stream unread for another connection', () => {
    const { call } = connectionOf(MAX_CHANNELS_PER_CONNECTION)
    const stream = new ReadableStream<Uint8Array>()
    expect(() => call([stream])).toThrow('open another with `connectionKey`')
    expect(stream.locked).toBe(false)
    expect(() => call([stream], crypto.randomUUID())).not.toThrow()
  })

  test('that is locked opens no channel', () => {
    const { call, openChannel } = connectionOf(MAX_CHANNELS_PER_CONNECTION - 1)
    const stream = new ReadableStream<Uint8Array>()
    stream.getReader()
    expect(() => call([stream])).toThrow('must be unlocked')
    expect(() => openChannel()).not.toThrow()
  })

  test('before a locked one leaves the earlier stream unread', async () => {
    const { call } = connectionOf(0)
    const earlier = sourceOf(42)
    const locked = new ReadableStream<Uint8Array>()
    locked.getReader()
    expect(() => call([earlier.stream, locked])).toThrow('must be unlocked')
    expect(earlier.cancels).toBe(0)
    expect(earlier.stream.locked).toBe(false)
    expect(await firstChunk(earlier.stream)).toEqual(new Uint8Array([42]))
  })

  test('with room for one channel of two leaves both streams unread for another connection', async () => {
    const { call } = connectionOf(MAX_CHANNELS_PER_CONNECTION - 1)
    const sources = [sourceOf(42), sourceOf(99)]
    const streams = sources.map((source) => source.stream)
    expect(() => call(streams)).toThrow('open another with `connectionKey`')
    expect(sources.map((source) => source.cancels)).toEqual([0, 0])
    expect(streams.map((stream) => stream.locked)).toEqual([false, false])
    // On another connection the call goes, and aborting it cancels the streams it reads.
    const abortController = new AbortController()
    expect(() => call(streams, crypto.randomUUID(), abortController)).not.toThrow()
    expect(streams.map((stream) => stream.locked)).toEqual([true, true])
    abortController.abort()
    await vi.waitFor(() => expect(sources.map((source) => source.cancels)).toEqual([1, 1]))
  })

  // Needs real GC, so it runs only under `node --expose-gc` and skips otherwise.
  test.skipIf(!hasGc)('that the app drops is collected once its call ends, with its cleanup', async () => {
    const { call } = connectionOf(0)
    const entries = (getGcRegistry() as unknown as { entries: Set<object> }).entries
    const earlier = new Set(entries)
    const added = () => [...entries].filter((entry) => !earlier.has(entry))
    // Calls and aborts inside a sync frame, so that only the WeakRef outlives it.
    const stream = (() => {
      const abortController = new AbortController()
      const { stream } = sourceOf(42)
      call([stream], undefined, abortController)
      abortController.abort()
      return new WeakRef(stream)
    })()
    expect(added()).toHaveLength(1)
    for (let i = 0; i < 8; i++) {
      ;(globalThis as { gc?: () => void }).gc!()
      await new Promise((resolve) => setTimeout(resolve, 25))
    }
    expect(stream.deref()).toBe(undefined)
    expect(added()).toEqual([])
  })

  test('followed by an extension value whose producer fails to start ends both channels, the stream cancelled once', async () => {
    const { call } = connectionOf(0)
    const aborts = vi.spyOn(ClientChannel.prototype, 'abort')
    const source = sourceOf(42)
    const unreadable = {}
    const extension: ReplacerType<any, ClientReplacerContext> = {
      prefix: '!TelefuncSpecUnreadable:',
      detect: (value): value is typeof unreadable => value === unreadable,
      replace: (_value, context) =>
        context.sendStream(() => {
          throw new Error('its source is locked')
        }),
    }
    expect(() => call([source.stream, unreadable], undefined, undefined, [extension])).toThrow(
      /upload\(\).*its source is locked/,
    )
    expect(new Set(aborts.mock.contexts).size).toBe(2)
    await vi.waitFor(() => expect(source.cancels).toBe(1))
    expect(source.stream.locked).toBe(false)
  })

  test('of a call aborted before it is made is left unread, with no channel opened', async () => {
    const { openChannel, connectionKey } = connectionOf(MAX_CHANNELS_PER_CONNECTION - 1)
    // A page, whose fetch fails as a browser's does once its signal aborted.
    vi.stubGlobal('window', {
      scrollY: 0,
      location: new URL('http://test.local/'),
      fetch: (_url: string, init: RequestInit) => Promise.reject(init.signal?.reason),
    })
    const source = sourceOf(42)
    const upload = withContext(
      (stream: ReadableStream<Uint8Array>) =>
        remoteTelefunctionCall('/pages/spec/upload.telefunc.ts', 'upload', [stream]),
      {
        signal: AbortSignal.abort(),
        telefuncUrl: 'http://test.local/_telefunc',
        channel: { transports: ['sse'], connectionKey },
      },
    )
    await expect(upload(source.stream)).rejects.toBeInstanceOf(Abort)
    expect(source.stream.locked).toBe(false)
    expect(source.cancels).toBe(0)
    expect(() => openChannel()).not.toThrow()
  })

  test('given twice fails before reading it', async () => {
    const { call } = connectionOf(0)
    const source = sourceOf(42)
    expect(() => call([source.stream, source.stream])).toThrow('given twice')
    expect(source.cancels).toBe(0)
    expect(source.stream.locked).toBe(false)
    expect(await firstChunk(source.stream)).toEqual(new Uint8Array([42]))
  })
})

describe('an uploaded File returned', () => {
  /** Uploads a File of `[1, 2, 3, 4, 5]` to a telefunction that returns `answer(file)`, and gives what the page gets. */
  async function roundTrip(answer: (uploaded: File) => unknown, streamTransport: StreamTransport) {
    const callContext = { telefuncFilePath: '/pages/spec/upload.telefunc.ts', telefunctionName: 'upload' }
    const file = new File([new Uint8Array([1, 2, 3, 4, 5])], 'a.bin', { type: 'application/octet-stream' })
    const { httpRequestBody } = serializeTelefunctionArguments(
      {
        ...callContext,
        channel: { transports: ['sse'] },
        abortController: new AbortController(),
        extensionRequestTypes: [],
        telefuncUrl: 'http://localhost/_telefunc',
      },
      [file],
    )
    const request = new Request('http://localhost/_telefunc', {
      method: 'POST',
      body: httpRequestBody,
      headers: { 'x-telefunc-request': 'bin' },
    })
    const requestContext = createRequestContext(request)
    const parsed = await parseHttpRequest({
      request,
      clientGone: request.signal,
      requestContext,
      logMalformedRequests: false,
      serverConfig: getServerConfig(),
    })
    if (parsed.isMalformedRequest || parsed.isSseRequest) throw new Error('expected a telefunction request')
    const resolved = parsed.resolveRequest((() => undefined) as never)
    if (resolved.isMalformedRequest) throw new Error('expected a resolved request')
    const result = serializeTelefunctionResult({
      ...callContext,
      telefunctionReturn: answer(resolved.telefunctionArgs[0] as File),
      telefunctionAborted: false,
      context: {},
      requestContext,
      streamTransport,
      useNodeStream: false,
      serverConfig: { log: { shieldErrors: { dev: false, prod: false } } },
    })
    if (result.type !== 'streaming') throw new Error('expected a streaming response')
    const contentType =
      streamTransport === STREAM_TRANSPORT.SSE_INLINE ? 'text/event-stream' : 'application/octet-stream'
    const response = new Response(result.body as ReadableStream<Uint8Array<ArrayBuffer>>, {
      headers: { 'content-type': contentType },
    })
    const { ret } = (await parseResponse(
      response,
      { ...callContext, abortController: new AbortController(), requestCloseHandlers: [], extensionResponseTypes: [] },
      { transports: ['sse'], telefuncUrl: 'http://localhost/_telefunc' },
    )) as { ret: unknown }
    return ret
  }

  for (const streamTransport of [STREAM_TRANSPORT.BINARY_INLINE, STREAM_TRANSPORT.SSE_INLINE]) {
    test(`as a slice arrives as a Blob of its range (${streamTransport})`, async () => {
      const sliced = await roundTrip((uploaded) => uploaded.slice(1, 4, 'text/plain'), streamTransport)
      expect(sliced).toBeInstanceOf(Blob)
      expect(sliced).not.toBeInstanceOf(File)
      const blob = sliced as Blob
      expect([blob.size, blob.type]).toEqual([3, 'text/plain'])
      expect(await blob.bytes()).toEqual(new Uint8Array([2, 3, 4]))
    })

    test(`whole arrives as the File (${streamTransport})`, async () => {
      const whole = await roundTrip((uploaded) => uploaded, streamTransport)
      expect(whole).toBeInstanceOf(File)
      const file = whole as File
      expect([file.name, file.size]).toEqual(['a.bin', 5])
      expect(await file.bytes()).toEqual(new Uint8Array([1, 2, 3, 4, 5]))
    })
  }
})
