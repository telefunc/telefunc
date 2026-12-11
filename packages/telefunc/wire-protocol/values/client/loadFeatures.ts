export { loadFeatures, loadedFeatures, loadedFeature, registerFeatures }
export type { Feature, Features }

import { getGlobalObject } from '../../../utils/getGlobalObject.js'
import { assertUsage } from '../../../utils/assert.js'
import { ConnectionError } from '../../../client/ConnectionError.js'
import type { CallAbort } from '../../../client/remoteTelefunctionCall/CallAbort.js'

/** Client code only calls carrying such values need, loaded by the first one unless an extension registered it. */
type Features = {
  /** Streams, files and promises a response carries. */
  streams?: typeof import('./streams.js')
  /** Channels with their transports: what a returned channel or function, and a stream that rides a channel, need. */
  channels?: typeof import('./channels.js')
  broadcasts?: typeof import('./broadcasts.js')
}
type Feature = keyof Features

const globalObject = getGlobalObject<{ loaded: Features; loading: { [F in Feature]?: Promise<void> } }>(
  'wire-protocol/values/client/loadFeatures.ts',
  { loaded: {}, loading: {} },
)

function loadedFeatures(): Features {
  return globalObject.loaded
}

/** Loads `features` once per page: an abort rejects at once, and a failed load is retried by the next call. */
async function loadFeatures(features: Feature[], abort: CallAbort): Promise<Features> {
  await abort.unlessAborted(async () => {
    try {
      await Promise.all(features.map((feature) => (globalObject.loading[feature] ??= importFeature(feature))))
    } catch (err) {
      throw new ConnectionError("Failed to load Telefunc's client code for this call: reload the page.", { cause: err })
    }
  })
  return globalObject.loaded
}

/** A loaded feature's code: an extension's value creates its channel or broadcast with what the extension loaded. */
function loadedFeature<F extends 'channels' | 'broadcasts'>(feature: F): NonNullable<Features[F]> {
  const loaded = globalObject.loaded[feature]
  assertUsage(
    loaded,
    `A Telefunc extension's value creates a ${feature === 'channels' ? 'channel' : 'broadcast'}, yet the page hasn't loaded Telefunc's code for it: the extension's client code should \`import 'telefunc/__internal/${feature}'\`.`,
  )
  return loaded
}

/** Registers the code an entry of `telefunc/__internal` imports statically, for the extensions that import it. */
function registerFeatures(features: {
  channels?: Features['channels']
  broadcasts?: Features['broadcasts']
}): void {
  Object.assign(globalObject.loaded, features)
}

const IMPORT = {
  streams: () => import('./streams.js'),
  // Dynamic-only wrappers so static `telefunc/__internal/{channels,broadcasts}` imports don't warn in Rollup.
  channels: () => import('./chunks/channels.js'),
  broadcasts: () => import('./chunks/broadcasts.js'),
} as const

async function importFeature(feature: Feature): Promise<void> {
  try {
    Object.assign(globalObject.loaded, { [feature]: await IMPORT[feature]() })
  } catch (err) {
    // The next call that needs it imports it again (whatwg/html#10327).
    delete globalObject.loading[feature]
    throw err
  }
}
