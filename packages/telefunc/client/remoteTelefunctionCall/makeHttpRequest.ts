export { makeHttpRequest }

import { parse } from '@brillout/json-serializer/parse'
import { assert, assertUsage } from '../../utils/assert.js'
import { isObject } from '../../utils/isObject.js'
import { isObjectOrFunction } from '../../utils/isObjectOrFunction.js'
import { getRichCode, loadRichCode, type RichClientCode } from '../../wire-protocol/values/client/code.js'
import type { ReviverType, TypeContract, ClientReviverContext } from '../../wire-protocol/values/types.js'
import { REQUEST_KIND, REQUEST_KIND_HEADER } from '../../wire-protocol/wire/requestKind.js'
import { makeAbortError, throwAbortError, throwBugError } from './errors.js'
import { getConnectionOptions } from './getConnectionOptions.js'
import { ShieldValidationError } from '../../shared/ShieldValidationError.js'
import { setAbortController } from '../abort.js'
import { addExtraCloseHandlers, setCloseHandlers, type CloseHandler } from '../close.js'
import type { CallAbort } from './CallAbort.js'
import { ConnectionError } from '../ConnectionError.js'
import type { Session } from '../../wire-protocol/channel/client/Session.js'
import { SERIALIZER_PREFIX_START, SESSION_HOME_HEADER, type ChannelTransports } from '../../wire-protocol/constants.js'
import {
  STATUS_CODE_SUCCESS,
  STATUS_CODE_THROW_ABORT,
  STATUS_CODE_MALFORMED_REQUEST,
  STATUS_CODE_INTERNAL_SERVER_ERROR,
  STATUS_CODE_SHIELD_VALIDATION_ERROR,
  STATUS_BODY_MALFORMED_REQUEST,
  STATUS_BODY_INTERNAL_SERVER_ERROR,
  STATUS_BODY_SHIELD_VALIDATION_ERROR,
} from '../../shared/constants.js'

const method = 'POST'

/** From the first character that serializing a string may escape. */
const ESCAPABLE_TAIL = /[/<\\"].*/s

type CallContext = {
  telefuncUrl: string
  httpRequestBody: string | Blob
  telefunctionName: string
  telefuncFilePath?: string
  headers: Record<string, string> | undefined
  fetch: typeof globalThis.fetch | undefined
  session: Session
  abort: CallAbort
  channel: { transports: ChannelTransports }
  requestCloseHandlers: CloseHandler[]
  openPending: (() => Promise<void>) | null
  extensionResponseTypes: ReviverType<TypeContract, ClientReviverContext>[]
  connectionKey?: string
  channelIdleTimeout?: number
}

async function makeHttpRequest(callContext: CallContext): Promise<unknown> {
  const isBinaryFrame = typeof callContext.httpRequestBody !== 'string'
  const requestKind = isBinaryFrame ? REQUEST_KIND.BINARY : REQUEST_KIND.TEXT
  const contentType = isBinaryFrame ? { 'Content-Type': 'application/octet-stream' } : { 'Content-Type': 'text/plain' }
  const requestKindHeader = { [REQUEST_KIND_HEADER]: requestKind }
  // Copied before anything is awaited: the app may change its `headers` object after the call.
  const headers = { ...contentType, ...requestKindHeader, ...callContext.headers }
  if (callContext.openPending) await callContext.openPending()
  // Cleared, as what the call returns may keep `callContext`.
  callContext.openPending = null
  const requestUrl = callContext.session.requestUrl(requestKind)
  let response: Response
  try {
    const fetch = callContext.fetch ?? globalThis.fetch
    response = await fetch(requestUrl, {
      method,
      body: callContext.httpRequestBody,
      credentials: 'same-origin',
      headers,
      signal: callContext.abort.signal,
    })
  } catch (err) {
    if (callContext.abort.signal.aborted) {
      throwAbortError(callContext.telefunctionName, callContext.telefuncFilePath, undefined)
    }
    throw new ConnectionError()
  }

  // The server named its session's home: the session's next requests name it.
  const home = response.headers.get(SESSION_HOME_HEADER)
  if (home) callContext.session.home = home
  const statusCode = response.status

  if (statusCode === STATUS_CODE_SUCCESS) {
    const parsed = await parseResult(response, callContext)
    assertUsage(isObject(parsed) && 'ret' in parsed, wrongInstallation({ method, callContext }))
    return parsed.ret
  } else if (statusCode === STATUS_CODE_THROW_ABORT) {
    const responseBody = await response.text()
    const parsed: unknown = parse(responseBody)
    assertUsage(isObject(parsed) && 'ret' in parsed, wrongInstallation({ method, callContext }))
    assert('abort' in parsed)
    throwAbortError(callContext.telefunctionName, callContext.telefuncFilePath, (parsed as { ret: unknown }).ret)
  } else if (statusCode === STATUS_CODE_INTERNAL_SERVER_ERROR) {
    const errMsg = await getErrMsg(STATUS_BODY_INTERNAL_SERVER_ERROR, response, callContext)
    throwBugError(errMsg)
  } else if (statusCode === STATUS_CODE_SHIELD_VALIDATION_ERROR) {
    const errMsg = await getErrMsg(
      STATUS_BODY_SHIELD_VALIDATION_ERROR,
      response,
      callContext,
      ' (if enabled: https://telefunc.com/log)',
    )
    throw new ShieldValidationError(errMsg)
  } else if (statusCode === STATUS_CODE_MALFORMED_REQUEST) {
    const responseBody = await response.text()
    assertUsage(responseBody === STATUS_BODY_MALFORMED_REQUEST, wrongInstallation({ method, callContext }))
    /* With Next.js 12: when renaming a `.telefunc.js` file the client makes a request with the new `.telefunc.js` name while the server is still serving the old `.telefunc.js` name. Seems like a race condition: trying again seems to fix the error.
    // This should never happen as the Telefunc Client shouldn't make invalid requests
    assert(false)
    */
    assertUsage(false, 'Try again. You may need to reload the page. (The client and server are out of sync.)')
  } else {
    assertUsage(
      statusCode !== 404,
      wrongInstallation({
        reason: 'a 404 HTTP response',
        method,
        isNotInstalled: true,
        callContext,
      }),
    )
    assertUsage(
      false,
      wrongInstallation({
        reason: `a status code \`${statusCode}\` which Telefunc never returns`,
        method,
        callContext,
      }),
    )
  }
}

// ===== Result =====

/** Parses what the telefunction returned. Loads the streams and channels code only for a result that may need it. */
async function parseResult(response: Response, callContext: CallContext): Promise<unknown> {
  const connection = getConnectionOptions(callContext)
  const loaded = getRichCode()
  if (loaded) return loaded.parseResponse(response, callContext, connection)

  const contentType = response.headers.get('content-type') ?? ''
  if (contentType.includes('application/octet-stream') || contentType.includes('text/event-stream')) {
    const rich = await loadResultCode(response, callContext)
    return rich.parseResponse(response, callContext, connection)
  }

  const body = await response.text()
  if (mayContainWireType(body, callContext.extensionResponseTypes)) {
    const rich = await loadResultCode(response, callContext)
    return rich.reviveResponse(body, callContext, connection, null)
  }
  return parsePlainResult(body, callContext)
}

async function loadResultCode(response: Response, { abort }: CallContext): Promise<RichClientCode> {
  try {
    const rich = await abort.race(loadRichCode())
    if (abort.signal.aborted) throw makeAbortError(undefined, abort.id)
    return rich
  } catch (err) {
    // Nothing will read the body. Its `cancel()` rejects where the call's abort ended it.
    response.body?.cancel().catch(() => {})
    if (abort.signal.aborted) return abort.rejectCall()
    abort.controller.abort()
    throw err
  }
}

/** Also true for a string of the app that holds a prefix: loading the code for it is harmless. */
function mayContainWireType(body: string, extensionTypes: CallContext['extensionResponseTypes']): boolean {
  if (body.includes(SERIALIZER_PREFIX_START)) return true
  for (const { prefix } of extensionTypes) {
    const literal = prefix.replace(ESCAPABLE_TAIL, '')
    if (body.includes(literal)) return true
  }
  return false
}

function parsePlainResult(body: string, callContext: CallContext): unknown {
  const parsed: unknown = parse(body)
  if (isObject(parsed) && isObjectOrFunction(parsed.ret)) {
    setAbortController(parsed.ret, callContext.abort.controller)
    setCloseHandlers(parsed.ret, new WeakMap())
    addExtraCloseHandlers(parsed.ret, callContext.requestCloseHandlers)
  }
  return parsed
}

// ===== Helpers =====

function wrongInstallation({
  reason = 'an HTTP response body that Telefunc never generates',
  callContext,
  method,
  isNotInstalled,
}: {
  reason?: string
  isNotInstalled?: true
  method: 'GET' | 'POST'
  callContext: { telefuncUrl: string }
}) {
  let msg = [`Telefunc doesn't seem to be `]
  if (!isNotInstalled) msg.push('(properly) ')
  msg.push('installed on your server')
  msg.push(...[`: the HTTP ${method} \`${callContext.telefuncUrl}\` request returned `, reason])
  msg.push(`, see https://telefunc.com/install`)
  return msg.join('')
}

async function getErrMsg(
  errMsg: typeof STATUS_BODY_INTERNAL_SERVER_ERROR | typeof STATUS_BODY_SHIELD_VALIDATION_ERROR,
  response: Response,
  callContext: { telefuncUrl: string },
  errMsgAddendum: ' (if enabled: https://telefunc.com/log)' | '' = '',
) {
  const responseBody = await response.text()
  assertUsage(responseBody === errMsg, wrongInstallation({ method, callContext }))
  return `${errMsg} — see server logs${errMsgAddendum}` as const
}
