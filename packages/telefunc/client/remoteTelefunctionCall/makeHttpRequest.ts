export { makeHttpRequest }

import { parse } from '@brillout/json-serializer/parse'
import { assert, assertUsage } from '../../utils/assert.js'
import { isObject } from '../../utils/isObject.js'
import { parseResponse } from '../../wire-protocol/values/client/response/parse.js'
import type { ReviverType, TypeContract, ClientReviverContext } from '../../wire-protocol/values/types.js'
import type { LazyResponseTypes } from '../extensions.js'
import { REQUEST_KIND, REQUEST_KIND_HEADER } from '../../wire-protocol/wire/requestKind.js'
import { throwAbortError, throwBugError } from './errors.js'
import { getConnectionOptions } from './getConnectionOptions.js'
import { type ShieldIssue, ShieldValidationError } from '../../shared/ShieldValidationError.js'
import { formatTelefuncId } from '../../shared/TelefuncId.js'
import type { CloseHandler } from '../close.js'
import type { CallAbort } from './CallAbort.js'
import { ConnectionError } from '../ConnectionError.js'
import { ClientConnection } from '../../wire-protocol/channel/client/ClientConnection.js'
import type { Session } from '../../wire-protocol/channel/client/Session.js'
import { SESSION_HOME_HEADER, type ChannelTransports } from '../../wire-protocol/constants.js'
import {
  STATUS_CODE_SUCCESS,
  STATUS_CODE_THROW_ABORT,
  STATUS_CODE_MALFORMED_REQUEST,
  STATUS_CODE_TOO_LARGE,
  STATUS_CODE_INTERNAL_SERVER_ERROR,
  STATUS_CODE_SHIELD_VALIDATION_ERROR,
  STATUS_BODY_MALFORMED_REQUEST,
  STATUS_BODY_TOO_LARGE,
  STATUS_BODY_INTERNAL_SERVER_ERROR,
  STATUS_BODY_SHIELD_VALIDATION_ERROR,
} from '../../shared/constants.js'

const method = 'POST'

/** What a proxy answers while it can't reach the server, such as during a restart. */
const STATUS_CODES_SERVER_AWAY = new Set([502, 503, 504])

async function makeHttpRequest(callContext: {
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
  usesChannels: boolean
  extensionResponseTypes: ReviverType<TypeContract, ClientReviverContext>[]
  extensionLazyResponseTypes: LazyResponseTypes[]
  callAgain: ClientReviverContext['callAgain']
  connectionKey?: string
  channelIdleTimeout?: number
}): Promise<unknown> {
  if (callContext.usesChannels && !ClientConnection.codeLoaded) {
    // Long calls sent first could hold all the browser's sockets to the host, which the download then waits for.
    await callContext.abort.race(callContext.session.connectionsLoaded())
  }
  const isBinaryFrame = typeof callContext.httpRequestBody !== 'string'
  const requestKind = isBinaryFrame ? REQUEST_KIND.BINARY : REQUEST_KIND.TEXT
  const requestUrl = callContext.session.requestUrl(requestKind)
  const contentType = isBinaryFrame ? { 'Content-Type': 'application/octet-stream' } : { 'Content-Type': 'text/plain' }
  const requestKindHeader = { [REQUEST_KIND_HEADER]: requestKind }
  let response: Response
  try {
    const fetch = callContext.fetch ?? globalThis.fetch
    response = await fetch(requestUrl, {
      method,
      body: callContext.httpRequestBody,
      credentials: 'same-origin',
      headers: {
        ...contentType,
        ...requestKindHeader,
        ...callContext.headers,
      },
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
    const parsed = await parseResponse(response, callContext, getConnectionOptions(callContext))
    assertUsage(isObject(parsed) && 'ret' in parsed, wrongInstallation({ method, callContext }))
    return parsed.ret
  } else if (statusCode === STATUS_CODE_THROW_ABORT) {
    const responseBody = await response.text()
    const parsed: unknown = parse(responseBody)
    assertUsage(isObject(parsed) && 'ret' in parsed, wrongInstallation({ method, callContext }))
    assert('abort' in parsed)
    throwAbortError(callContext.telefunctionName, callContext.telefuncFilePath, (parsed as { ret: unknown }).ret)
  } else if (statusCode === STATUS_CODE_INTERNAL_SERVER_ERROR) {
    const body = await response.text()
    assertUsage(body === STATUS_BODY_INTERNAL_SERVER_ERROR, wrongInstallation({ method, callContext }))
    throwBugError()
  } else if (statusCode === STATUS_CODE_SHIELD_VALIDATION_ERROR) {
    const issues = parseShieldIssues(await response.text())
    assertUsage(issues, wrongInstallation({ method, callContext }))
    const message = `${STATUS_BODY_SHIELD_VALIDATION_ERROR} — see server logs (if enabled: https://telefunc.com/log)`
    throw new ShieldValidationError(message, issues)
  } else if (STATUS_CODES_SERVER_AWAY.has(statusCode)) {
    throw new ConnectionError()
  } else if (statusCode === STATUS_CODE_MALFORMED_REQUEST) {
    const responseBody = await response.text()
    assertUsage(responseBody === STATUS_BODY_MALFORMED_REQUEST, wrongInstallation({ method, callContext }))
    /* With Next.js 12: when renaming a `.telefunc.js` file the client makes a request with the new `.telefunc.js` name while the server is still serving the old `.telefunc.js` name. Seems like a race condition: trying again seems to fix the error.
    // This should never happen as the Telefunc Client shouldn't make invalid requests
    assert(false)
    */
    assertUsage(false, 'Try again. You may need to reload the page. (The client and server are out of sync.)')
  } else if (statusCode === STATUS_CODE_TOO_LARGE) {
    const responseBody = await response.text().catch(() => '')
    // The server never runs the call, so nothing would read the streams it was passed.
    callContext.abort.controller.abort()
    const call = formatTelefuncId(callContext)
    assertUsage(
      responseBody.startsWith(STATUS_BODY_TOO_LARGE),
      `Send less data to ${call}, or raise the limit of what is in front of Telefunc: it answered 413`,
    )
    assertUsage(
      false,
      `Send less data to ${call}, or raise config.maxPayloadSize (${responseBody}), see https://telefunc.com/maxPayloadSize`,
    )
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

function parseShieldIssues(body: string): ShieldIssue[] | null {
  if (body === STATUS_BODY_SHIELD_VALIDATION_ERROR) return []
  let parsed: unknown
  try {
    parsed = JSON.parse(body)
  } catch {
    return null
  }
  if (!isObject(parsed) || parsed.error !== STATUS_BODY_SHIELD_VALIDATION_ERROR) return null
  const { issues } = parsed
  if (Array.isArray(issues) && issues.every(isShieldIssue)) return issues
  return null
}

function isShieldIssue(issue: unknown): issue is ShieldIssue {
  if (!isObject(issue) || typeof issue.argument !== 'number' || typeof issue.message !== 'string') return false
  return Array.isArray(issue.path) && issue.path.every((key) => typeof key === 'string' || typeof key === 'number')
}
