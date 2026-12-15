export { makeHttpRequest }

import { parse } from '@brillout/json-serializer/parse'
import { assert, assertUsage } from '../../utils/assert.js'
import { isObject } from '../../utils/isObject.js'
import { parseResponse } from '../../wire-protocol/values/client/response/parse.js'
import type { ReviverType, TypeContract, ClientReviverContext } from '../../wire-protocol/values/types.js'
import { REQUEST_KIND, REQUEST_KIND_HEADER } from '../../wire-protocol/wire/requestKind.js'
import { makeAbortError, throwAbortError, throwBugError } from './errors.js'
import { getConnectionOptions } from './getConnectionOptions.js'
import { ShieldValidationError } from '../../shared/ShieldValidationError.js'
import type { CloseHandler } from '../close.js'
import type { CallAbort } from './CallAbort.js'
import type * as Channels from '../../wire-protocol/values/client/channels.js'
import { ConnectionError } from '../ConnectionError.js'
import { loadClientCode, loadedChannels } from './loadClientCode.js'
import { ownValue } from '../../wire-protocol/values/ownValue.js'
import {
  abortRequestValues,
  type OpenedRequestValue,
  type RequestValues,
} from '../../wire-protocol/values/client/request/registry.js'
import { isObjectOrFunction } from '../../utils/isObjectOrFunction.js'
import type { Session } from '../../wire-protocol/channel/client/Session.js'
import { SESSION_HOME_HEADER, type ChannelTransports } from '../../wire-protocol/constants.js'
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
  requestValues: RequestValues
  extensionResponseTypes: ReviverType<TypeContract, ClientReviverContext>[]
  connectionKey?: string
  channelIdleTimeout?: number
}

async function makeHttpRequest(callContext: CallContext): Promise<unknown> {
  const isBinaryFrame = typeof callContext.httpRequestBody !== 'string'
  const requestKind = isBinaryFrame ? REQUEST_KIND.BINARY : REQUEST_KIND.TEXT
  const requestUrl = callContext.session.requestUrl(requestKind)
  const contentType = isBinaryFrame ? { 'Content-Type': 'application/octet-stream' } : { 'Content-Type': 'text/plain' }
  const requestKindHeader = { [REQUEST_KIND_HEADER]: requestKind }
  let requestInit: RequestInit
  try {
    // Read as the call is made: the app may change its headers right after.
    requestInit = {
      method,
      body: callContext.httpRequestBody,
      credentials: 'same-origin',
      headers: {
        ...contentType,
        ...requestKindHeader,
        ...callContext.headers,
      },
      signal: callContext.abort.signal,
    }
  } catch {
    // The call isn't made: abort channels created for its arguments.
    abortRequestValues(callContext.requestValues.opened, makeAbortError(undefined, callContext))
    throwRequestFailed(callContext)
  }
  const { opened, pending } = callContext.requestValues
  // Unless it waits for the channels code, `fetch()` runs as the call is made: the app may change what its `fetch` reads
  // right after.
  const requestCloseHandlers =
    pending.length === 0
      ? ownRequestValues(opened, callContext)
      : openRequestValues(loadedChannels ?? (await loadChannels(callContext)), callContext)
  // Release strong references to sent arguments while awaiting the HTTP response.
  opened.length = 0
  pending.length = 0
  let response: Response
  try {
    const fetch = callContext.fetch ?? globalThis.fetch
    response = await fetch(requestUrl, requestInit)
  } catch {
    throwRequestFailed(callContext)
  }

  // The server named its session's home: the session's next requests name it.
  const home = response.headers.get(SESSION_HOME_HEADER)
  if (home) callContext.session.home = home
  const statusCode = response.status

  if (statusCode === STATUS_CODE_SUCCESS) {
    // What the call returns may keep this context long after the call: the values the call sent stay out of it.
    const responseContext = {
      telefunctionName: callContext.telefunctionName,
      telefuncFilePath: callContext.telefuncFilePath,
      abort: callContext.abort,
      requestCloseHandlers,
      extensionResponseTypes: callContext.extensionResponseTypes,
    }
    const parsed = await parseResponse(response, responseContext, getConnectionOptions(callContext))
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

// ===== Helpers =====

/** Opens the channels of the values the call sends, then owns every value. Owned after its channel opened, as a
 *  channel's transports must hear `pagehide` before the page's GC registry does. */
function openRequestValues(channels: typeof Channels, callContext: CallContext): CloseHandler[] {
  const { opened, pending } = callContext.requestValues
  try {
    // Aborted, the call opens no channel.
    if (callContext.abort.signal.aborted) {
      throwAbortError(callContext.telefunctionName, callContext.telefuncFilePath, undefined)
    }
    const connection = getConnectionOptions(callContext)
    for (const { value, open } of pending) opened.push({ value, ...open(channels, connection) })
  } catch (err) {
    // The call isn't made: abort the channels of its arguments.
    abortRequestValues(opened, makeAbortError(undefined, callContext))
    throw err
  }
  return ownRequestValues(opened, callContext)
}

/** The channels code, which the page loads with the first call that sends a channel. */
async function loadChannels(callContext: CallContext): Promise<typeof Channels> {
  try {
    const { channels } = await loadClientCode(callContext.abort, { channels: true })
    assert(channels)
    return channels
  } catch (err) {
    // The call isn't made: abort the values of its arguments.
    abortRequestValues(callContext.requestValues.opened, makeAbortError(undefined, callContext))
    throw err
  }
}

/** Owns the values the call sends: once the app lets one go, it closes. */
function ownRequestValues(opened: OpenedRequestValue[], callContext: CallContext): CloseHandler[] {
  const closeHandlers: CloseHandler[] = []
  for (const { value, close, abort } of opened) {
    // Track the user's actual value — when they drop all references to it, close.
    // (Unlike the response side, we don't create a value here; the user already
    //  holds the original, so it serves as its own GC anchor.)
    assert(isObjectOrFunction(value))
    ownValue(value, { close, abort }, { abort: callContext.abort, gcRegistry: callContext.session.gcRegistry })
    closeHandlers.push(close)
  }
  return closeHandlers
}

/** Reports an aborted call as Abort and other fetch failures as ConnectionError. */
function throwRequestFailed(callContext: CallContext): never {
  if (callContext.abort.signal.aborted) {
    throwAbortError(callContext.telefunctionName, callContext.telefuncFilePath, undefined)
  }
  throw new ConnectionError()
}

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
