import { describe, expect, test } from 'vitest'
import { stringify } from '@brillout/json-serializer/stringify'
import { parseHttpRequest } from './parseHttpRequest.js'
import { createRequestContext } from '../context/requestContext.js'
import { getServerConfig } from '../serverConfig.js'
import { encodeRequestEnvelope } from '../../../wire-protocol/wire/envelope.js'
import { SERIALIZER_PREFIX_FILE, SERIALIZER_PREFIX_FUNCTION } from '../../../wire-protocol/constants.js'

describe('a call whose argument metadata no Telefunc client sends is malformed', () => {
  const file = (metadata: Record<string, unknown>) => SERIALIZER_PREFIX_FILE + stringify(metadata)
  const fileOf = (size: unknown) => file({ index: 0, name: 'a.txt', size, type: 'text/plain', lastModified: 0 })
  const fn = (channelId: unknown) => SERIALIZER_PREFIX_FUNCTION + stringify({ channelId })

  for (const size of [Number.NaN, -1, 1.5]) {
    test(`a File of size ${size}`, async () => {
      expect(await resolve({ args: [fileOf(size)] }, new Uint8Array(1))).toBe('malformed')
    })
  }

  test('a File of a text call', async () => {
    expect(await resolve({ args: [fileOf(1)] })).toBe('malformed')
  })

  test('two Files of one index', async () => {
    expect(await resolve({ args: [fileOf(1), fileOf(1)] }, new Uint8Array(2))).toBe('malformed')
  })

  test('a File outside the arguments', async () => {
    expect(await resolve({ args: [], extensions: { x: { y: fileOf(1) } } }, new Uint8Array(1))).toBe('malformed')
  })

  test('two functions of one channel id', async () => {
    const channelId = crypto.randomUUID()
    expect(await resolve({ args: [fn(channelId), fn(channelId)] })).toBe('malformed')
  })

  test('a function of a channel id that is no string', async () => {
    expect(await resolve({ args: [fn(1)] })).toBe('malformed')
  })

  test('a File of a binary call and a function revive', async () => {
    expect(await resolve({ args: [fileOf(1), fn(crypto.randomUUID())] }, new Uint8Array(1))).toBe('revived')
  })
})

/** Parses and revives a call of `fields`, a binary one carrying `bytes` where given. */
async function resolve(fields: Record<string, unknown>, bytes?: Uint8Array<ArrayBuffer>) {
  const metadata = JSON.stringify({ file: '/spec/x.telefunc.ts', name: 'x', ...fields })
  const request = new Request('http://localhost/_telefunc', {
    method: 'POST',
    body: bytes ? encodeRequestEnvelope(metadata, [bytes]) : metadata,
    headers: { 'x-telefunc-request': bytes ? 'bin' : 'txt' },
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
  requestContext.markCallFailed()
  return resolved.isMalformedRequest ? 'malformed' : 'revived'
}
