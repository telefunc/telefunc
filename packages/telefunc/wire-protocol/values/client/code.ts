export { getRichCode, loadRichCode }
export type { RichClientCode }

import { ConnectionError } from '../../../client/ConnectionError.js'
import { getGlobalObject } from '../../../utils/getGlobalObject.js'

/** The code of streams and channels. */
type RichClientCode = typeof import('./rich.js')

type State = { loading: Promise<RichClientCode> | null; loaded: RichClientCode | null }
const globalObject = getGlobalObject<State>('wire-protocol/values/client/code.ts', { loading: null, loaded: null })

function getRichCode(): RichClientCode | null {
  return globalObject.loaded
}

function loadRichCode(): Promise<RichClientCode> {
  globalObject.loading ??= importRichCode()
  return globalObject.loading
}

async function importRichCode(): Promise<RichClientCode> {
  try {
    globalObject.loaded = await import('./rich.js')
    return globalObject.loaded
  } catch (err) {
    // The next call that needs the code tries again.
    globalObject.loading = null
    throw new ConnectionError(undefined, { cause: err })
  }
}
