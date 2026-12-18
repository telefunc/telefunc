export { loadClientCode, loadStreams, loadChannels, linkChannels, getLoadedChannels, getLinkedChannels }
export type { ClientCode }

import { ConnectionError } from '../ConnectionError.js'
import { assert, assertUsage } from '../../utils/assert.js'
import { getGlobalObject } from '../../utils/getGlobalObject.js'
import type { CallAbort } from './CallAbort.js'
import type * as Streams from '../../wire-protocol/values/client/chunks/streams.js'
import type * as Channels from '../../wire-protocol/values/client/chunks/channels.js'

/** The code of streams and of channels, loaded on demand unless linked upfront. */
type ClientCode = { streams?: typeof Streams; channels?: typeof Channels }

/** `channelsLinked`: an extension's import of `telefunc/__internal/channels` linked the channels code, which the
 *  extension needs as its values are serialized, before any call loads it. */
const globalObject = getGlobalObject<ClientCode & { channelsLinked: boolean }>('client/loadClientCode.ts', () => ({
  channelsLinked: false,
}))

/** Loads the code a call needs, or fails the call as its abort or a failed request does. */
async function loadClientCode(abort: CallAbort, needs: { streams?: boolean; channels?: boolean }): Promise<ClientCode> {
  if (!needs.streams && !needs.channels) return {}
  const [streams, channels] = await runLoad(abort, () =>
    Promise.all([needs.streams ? importStreams() : undefined, needs.channels ? importChannels() : undefined]),
  )
  return { streams, channels }
}

function loadStreams(abort: CallAbort): Promise<typeof Streams> {
  return runLoad(abort, importStreams)
}

function loadChannels(abort: CallAbort): Promise<typeof Channels> {
  return runLoad(abort, importChannels)
}

function linkChannels(channels: typeof Channels): void {
  globalObject.channels = channels
  globalObject.channelsLinked = true
}

/** The channels code the page has, linked or loaded: a call that sends a channel opens it without waiting. */
function getLoadedChannels(): typeof Channels | undefined {
  return globalObject.channels
}

/** The channels code an extension opens channels with as its values are serialized. */
function getLinkedChannels(): typeof Channels {
  assertUsage(
    globalObject.channelsLinked,
    "A request extension that opens channels must import 'telefunc/__internal/channels' where it is registered.",
  )
  const { channels } = globalObject
  assert(channels)
  return channels
}

async function runLoad<Code>(abort: CallAbort, work: () => Promise<Code>): Promise<Code> {
  // Aborted, the call loads nothing.
  abort.throwIfAborted()
  return abort.raceCall(work())
}

async function importStreams(): Promise<typeof Streams> {
  globalObject.streams ??= await loadChunk(() => import('../../wire-protocol/values/client/chunks/streams.js'))
  return globalObject.streams
}

async function importChannels(): Promise<typeof Channels> {
  globalObject.channels ??= await loadChunk(() => import('../../wire-protocol/values/client/chunks/channels.js'))
  return globalObject.channels
}

/** A failed import isn't kept: the next call asks the loader again (whatwg/html#10327). */
async function loadChunk<Chunk>(importChunk: () => Promise<Chunk>): Promise<Chunk> {
  try {
    return await importChunk()
  } catch (err) {
    throw new ConnectionError("Failed to load Telefunc's client code for this call: reload the page.", { cause: err })
  }
}
