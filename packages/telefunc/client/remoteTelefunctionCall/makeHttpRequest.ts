export { makeHttpRequest }

import { assertUsage } from '../../utils/assert.js'
import { describeAnswer, mimeTypeOf } from '../../wire-protocol/readAnswer.js'
import { parseResponse, parseResult, readText } from '../../wire-protocol/values/client/response/parse.js'
import type { ReviverType, TypeContract, ClientReviverContext } from '../../wire-protocol/values/types.js'
import type { LazyResponseTypes } from '../extensions.js'
import { NetworkError } from '../../shared/NetworkError.js'
import { REFUSAL_MEDIA_TYPE, WIRE_VERSION_REFUSAL, parseRefusal } from '../../wire-protocol/refusal.js'
import { REQUEST_KIND, REQUEST_KIND_HEADER, REQUEST_KIND_PARAM } from '../../wire-protocol/wire/requestKind.js'
import { makeShieldError, throwAbortError, throwBugError } from './errors.js'
import { getConnectionOptions } from './getConnectionOptions.js'
import type { ShieldIssue } from '../../shared/ShieldValidationError.js'
import { formatTelefuncId, type TelefuncId } from '../../shared/TelefuncId.js'
import type { CloseHandler } from '../close.js'
import type { CallAbort } from './CallAbort.js'
import { ClientConnection } from '../../wire-protocol/channel/client/ClientConnection.js'
import type { Session } from '../../wire-protocol/channel/client/Session.js'
import { SESSION_HOME_HEADER, STATUS_CODE_WIRE_VERSION, type ChannelTransports } from '../../wire-protocol/constants.js'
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

const ERROR_STATUSES = new Set<number>([
  STATUS_CODE_THROW_ABORT,
  STATUS_CODE_INTERNAL_SERVER_ERROR,
  STATUS_CODE_SHIELD_VALIDATION_ERROR,
  STATUS_CODE_MALFORMED_REQUEST,
  STATUS_CODE_TOO_LARGE,
])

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
    const request = fetch(requestUrl, {
      method: 'POST',
      body: callContext.httpRequestBody,
      credentials: 'same-origin',
      headers: {
        ...contentType,
        ...requestKindHeader,
        ...callContext.headers,
      },
      signal: callContext.abort.signal,
    })
    response = await callContext.abort.race(request)
  } catch (cause) {
    if (callContext.abort.signal.aborted) throw cause
    throw new NetworkError('No Server Connection', false, { cause })
  }

  const status = response.status
  const type = checkAnswer(response, callContext)

  // The server named its session's home: the session's next requests name it.
  const home = response.headers.get(SESSION_HOME_HEADER)
  if (home) callContext.session.home = home
  if (status === STATUS_CODE_SUCCESS) {
    const parsed = await parseResponse(response, callContext, getConnectionOptions(callContext), type)
    return parsed.ret
  }

  const call = formatTelefuncId(callContext)
  if (status === STATUS_CODE_TOO_LARGE) {
    let body: string
    try {
      body = await callContext.abort.race(response.text())
    } catch (cause) {
      if (callContext.abort.signal.aborted) throw cause
      proxyLimit(call)
    }
    if (!body.startsWith(STATUS_BODY_TOO_LARGE)) proxyLimit(call)
    assertUsage(
      false,
      `Send less data to ${call}, or raise config.maxPayloadSize (${body}), see https://telefunc.com/maxPayloadSize`,
    )
  }

  const body = await readText(response, callContext.abort)
  if (status === STATUS_CODE_THROW_ABORT) {
    const parsed = parseResult(body, callContext, status)
    throwAbortError(callContext.telefunctionName, callContext.telefuncFilePath, parsed.ret)
  }
  if (status === STATUS_CODE_INTERNAL_SERVER_ERROR && body === STATUS_BODY_INTERNAL_SERVER_ERROR) throwBugError()
  if (status === STATUS_CODE_SHIELD_VALIDATION_ERROR) {
    const issues = parseShieldIssues(body)
    if (issues) throw makeShieldError(issues)
  }
  if (status === STATUS_CODE_MALFORMED_REQUEST && body === STATUS_BODY_MALFORMED_REQUEST) {
    assertUsage(false, 'Try again. You may need to reload the page. (The client and server are out of sync.)')
  }
  assertUsage(
    false,
    `The answer to ${call} has an unexpected body for status ${status}. ` +
      'Pass on the response of telefunc.serve() unchanged, see https://telefunc.com/serve',
  )
}

function checkAnswer(response: Response, callContext: TelefuncId & { telefuncUrl: string }): string {
  const { status } = response
  const mime = mimeTypeOf(response)
  const type = mime?.essence
  const knownStatus = status === STATUS_CODE_SUCCESS || ERROR_STATUSES.has(status)
  const inline = type === 'application/octet-stream' || type === 'text/event-stream'
  const validType = type === 'text/plain' || (status === STATUS_CODE_SUCCESS && inline && response.body)
  const used = response.bodyUsed || response.body?.locked
  if (knownStatus && validType && !used) return type

  response.body?.cancel().catch(() => {})
  if (STATUS_CODES_SERVER_AWAY.has(status)) throw new NetworkError('No Server Connection', false)
  const call = formatTelefuncId(callContext)
  if (status === STATUS_CODE_TOO_LARGE) proxyLimit(call)
  assertUsage(!used, `The fetch hook already read or locked the answer to ${call}. Return the unread response.`)
  if (status === STATUS_CODE_WIRE_VERSION && mime?.essence === REFUSAL_MEDIA_TYPE) {
    if (parseRefusal(mime.value).kind === 'reload') {
      throw new NetworkError(WIRE_VERSION_REFUSAL.reason, false, { needsReload: true })
    }
  }
  if (status === STATUS_CODE_MALFORMED_REQUEST && type === REFUSAL_MEDIA_TYPE) {
    assertUsage(
      false,
      `The ${REQUEST_KIND_HEADER} header of ${call} is missing, invalid or conflicts with ${REQUEST_KIND_PARAM}. ` +
        'Forward the request headers and URL unchanged, see https://telefunc.com/serve',
    )
  }
  const answer = `The answer to ${call} was ${describeAnswer(response)}`
  assertUsage(
    knownStatus,
    `${answer}. Telefunc doesn't seem to be installed at ${callContext.telefuncUrl}, see https://telefunc.com/start#set-it-up`,
  )
  assertUsage(
    false,
    `${answer}. Pass on the status, headers and body of telefunc.serve() unchanged, see https://telefunc.com/serve`,
  )
}

function proxyLimit(call: string): never {
  assertUsage(false, `Send less data to ${call}, or raise the limit of what is in front of Telefunc: it answered 413`)
}

function parseShieldIssues(body: string): ShieldIssue[] | null {
  if (body === STATUS_BODY_SHIELD_VALIDATION_ERROR) return []
  try {
    const { error, issues }: { error: string; issues: ShieldIssue[] } = JSON.parse(body)
    if (error === STATUS_BODY_SHIELD_VALIDATION_ERROR && Array.isArray(issues)) return issues
  } catch {}
  return null
}
