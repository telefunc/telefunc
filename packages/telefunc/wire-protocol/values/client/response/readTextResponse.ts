export { readTextResponse }

import { abortable, throwAbortError } from '../../../../client/remoteTelefunctionCall/errors.js'
import { chromiumSharedTextDecoderInput } from '../../../../workarounds/chromiumSharedTextDecoder.js'
import { createTextDecoder } from '../../../wire/envelope.js'

const initialResponseText = globalThis.Response?.prototype.text
const NATIVE_METHOD = /^function \w+\(\)\s*\{\s*\[native code\]\s*\}$/
const typedArrayPrototype = Object.getPrototypeOf(Uint8Array.prototype)

/** A text body, read as `response.text()` reads it, but that the call's abort cancels: an app's `config.fetch` may
 *  return a body the call's signal doesn't end. */
async function readTextResponse(
  response: Response,
  callContext: { abortController: AbortController; telefunctionName: string; telefuncFilePath: string },
): Promise<string> {
  const body = hasNativeText(response) ? response.body : null
  if (!body) return abortable(callContext, () => response.text())
  // A reader checks only the lock, where `.text()` also refuses a body read before.
  if (response.bodyUsed) throw new TypeError('Body has already been used')
  const { signal } = callContext.abortController
  const reader = body.getReader()
  const cancel = () => {
    reader.cancel().catch(() => {})
  }
  signal.addEventListener('abort', cancel, { once: true })
  if (signal.aborted) cancel()
  const decoder = createTextDecoder()
  let text = ''
  try {
    for (;;) {
      const { done, value } = await reader.read()
      if (signal.aborted) break
      if (done) return text + decoder.decode()
      // The intrinsic tag getter checks the type of the array across realms.
      if (Reflect.get(typedArrayPrototype, Symbol.toStringTag, value) !== 'Uint8Array') {
        throw new TypeError('Response body chunks must be Uint8Array')
      }
      const { buffer } = value
      if ((buffer as ArrayBuffer).detached) throw new TypeError('Response body chunk buffer is detached')
      text += decoder.decode(chromiumSharedTextDecoderInput(value), { stream: true })
    }
  } catch (err) {
    // Fetch can error the body on abort. For other failures, attempt cancellation and keep the read error.
    if (!signal.aborted) {
      cancel()
      throw err
    }
  } finally {
    signal.removeEventListener('abort', cancel)
    reader.releaseLock()
  }
  // The read ends early only on the call's abort.
  throwAbortError(callContext.telefunctionName, callContext.telefuncFilePath, undefined)
}

function hasNativeText(response: Response): boolean {
  const { text } = response
  if (
    typeof text !== 'function' ||
    Object.prototype.hasOwnProperty.call(response, 'text') ||
    Object.prototype.toString.call(response) !== '[object Response]'
  )
    return false
  if (NATIVE_METHOD.test(Function.prototype.toString.call(text))) return true
  // Node implements both methods in JavaScript.
  const proto = Object.getPrototypeOf(response)
  return (
    text === initialResponseText &&
    text === proto?.text &&
    !(typeof proto?.clone === 'function' && NATIVE_METHOD.test(Function.prototype.toString.call(proto.clone)))
  )
}
