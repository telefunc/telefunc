import { describe, expect, test } from 'vitest'
import { serializeTelefunctionResult } from '../../../../node/server/runTelefunc/serializeTelefunctionResult.js'
import { createRequestContext } from '../../../../node/server/context/requestContext.js'
import { parseResponse } from '../../client/response/parse.js'
import { STREAM_TRANSPORT } from '../../../constants.js'
import { decodeIndexedFrame, decodeU32 } from '../../../wire/envelope.js'
import { PUMP_TAG } from '../../sendChunks.js'

const MiB = 1024 * 1024

describe.each([STREAM_TRANSPORT.BINARY_INLINE, STREAM_TRANSPORT.SSE_INLINE])('inline streams over %s', (transport) => {
  test('the 257th stream gets its own bytes', async () => {
    const streams = Array.from({ length: 257 }, (_, i) => streamOf([new Uint8Array([i % 256, i >> 8])]))
    const ret = (await roundTrip(streams, transport)) as ReadableStream<Uint8Array>[]
    const read = await Promise.all(ret.map(readAll))
    expect(read[256]).toEqual([new Uint8Array([0, 1])])
    expect(read[0]).toEqual([new Uint8Array([0, 0])])
  })

  test('a stream gets its empty chunk, and a chunk sent in parts whole', async () => {
    const big = new Uint8Array(3 * MiB + 1).fill(7)
    const ret = (await roundTrip(streamOf([new Uint8Array(0), big]), transport)) as ReadableStream<Uint8Array>
    const chunks = await readAll(ret)
    expect(chunks.map((chunk) => chunk.byteLength)).toEqual([0, big.byteLength])
    expect(chunks[1]?.every((byte) => byte === 7)).toBe(true)
  })
})

test("another stream's chunk goes between the parts of a large chunk", async () => {
  const body = serialize(
    [streamOf([new Uint8Array(3 * MiB + 1)]), streamOf([new Uint8Array([1])])],
    STREAM_TRANSPORT.BINARY_INLINE,
  )
  const bytes = new Uint8Array(await new Response(body).arrayBuffer())
  let at = 4 + decodeU32(bytes)
  const frames: string[] = []
  for (let length = decodeU32(bytes.subarray(at)); length !== 0; length = decodeU32(bytes.subarray(at))) {
    const { tag, index } = decodeIndexedFrame(bytes.slice(at + 4, at + 4 + length))
    frames.push(`${index}:${Object.entries(PUMP_TAG).find(([, value]) => value === tag)?.[0]}`)
    at += 4 + length
  }
  expect(frames.slice(0, 2)).toEqual(['0:PART', '1:DATA'])
  expect(frames.filter((frame) => frame.startsWith('0:'))).toEqual(['0:PART', '0:PART', '0:PART', '0:DATA', '0:END'])
})

function streamOf(chunks: Uint8Array[]): ReadableStream<Uint8Array> {
  return new ReadableStream({
    start(controller) {
      for (const chunk of chunks) controller.enqueue(chunk)
      controller.close()
    },
  })
}

async function readAll(stream: ReadableStream<Uint8Array>): Promise<Uint8Array[]> {
  const chunks: Uint8Array[] = []
  for await (const chunk of stream) chunks.push(chunk)
  return chunks
}

function serialize(
  telefunctionReturn: unknown,
  streamTransport: (typeof STREAM_TRANSPORT)[keyof typeof STREAM_TRANSPORT],
) {
  const result = serializeTelefunctionResult({
    telefunctionReturn,
    telefunctionName: 'testFn',
    telefuncFilePath: '/pages/spec/inline.telefunc.ts',
    telefunctionAborted: false,
    context: {},
    requestContext: createRequestContext(new Request('http://localhost/_telefunc', { method: 'POST' })),
    streamTransport,
    useNodeStream: false,
    serverConfig: { log: { shieldErrors: { dev: false, prod: false } } },
  })
  if (result.type === 'text') throw new Error('expected an inline response')
  return result.body as ReadableStream<Uint8Array<ArrayBuffer>>
}

async function roundTrip(
  telefunctionReturn: unknown,
  streamTransport: (typeof STREAM_TRANSPORT)[keyof typeof STREAM_TRANSPORT],
): Promise<unknown> {
  const contentType = streamTransport === STREAM_TRANSPORT.SSE_INLINE ? 'text/event-stream' : 'application/octet-stream'
  const response = new Response(serialize(telefunctionReturn, streamTransport), {
    headers: { 'content-type': contentType },
  })
  const parsed = (await parseResponse(
    response,
    {
      telefunctionName: 'testFn',
      telefuncFilePath: '/pages/spec/inline.telefunc.ts',
      abortController: new AbortController(),
      requestCloseHandlers: [],
      extensionResponseTypes: [],
    },
    { transports: ['sse'], telefuncUrl: 'http://localhost/_telefunc' },
  )) as { ret: unknown }
  return parsed.ret
}
