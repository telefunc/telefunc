export { loadClientCode, loadStreams, loadChannels, linkChannels, getLoadedChannels, getLinkedChannels }
export type { ClientCode }

import { ConnectionError } from '../ConnectionError.js'
import { assert, assertUsage } from '../../utils/assert.js'
import { getGlobalObject } from '../../utils/getGlobalObject.js'
import type { CallAbort } from './CallAbort.js'
import type * as Streams from '../../wire-protocol/values/client/chunks/streams.js'
import type * as Channels from '../../wire-protocol/values/client/channels.js'

type ClientCode = { streams?: typeof Streams; channels?: typeof Channels }

/** An extension must link channels before synchronous argument serialization. */
const globalObject = getGlobalObject<ClientCode & { channelsLinked: boolean }>('client/loadClientCode.ts', () => ({
  channelsLinked: false,
}))

async function loadClientCode(abort: CallAbort, needs: { streams?: boolean; channels?: boolean }): Promise<ClientCode> {
  if (!needs.streams && !needs.channels) return {}
  const [streams, channels] = await abort.raceCall(() =>
    Promise.all([needs.streams ? importStreams() : undefined, needs.channels ? importChannels() : undefined]),
  )
  return { streams, channels }
}

function loadStreams(abort: CallAbort): Promise<typeof Streams> {
  return abort.raceCall(importStreams)
}

function loadChannels(abort: CallAbort): Promise<typeof Channels> {
  return abort.raceCall(importChannels)
}

function linkChannels(channels: typeof Channels): void {
  globalObject.channels = channels
  globalObject.channelsLinked = true
}

function getLoadedChannels(): typeof Channels | undefined {
  return globalObject.channels
}

function getLinkedChannels(): typeof Channels {
  assertUsage(
    globalObject.channelsLinked,
    "A request extension that opens channels must import 'telefunc/__internal/channels' where it is registered.",
  )
  const { channels } = globalObject
  assert(channels)
  return channels
}

async function importStreams(): Promise<typeof Streams> {
  globalObject.streams ??= await loadChunk(() => import('../../wire-protocol/values/client/chunks/streams.js'))
  return globalObject.streams
}

async function importChannels(): Promise<typeof Channels> {
  globalObject.channels ??= await loadChunk(() => import('../../wire-protocol/values/client/chunks/channels.js'))
  return globalObject.channels
}

/** After a failed import the next call asks the loader again. */
async function loadChunk<Chunk>(importChunk: () => Promise<Chunk>): Promise<Chunk> {
  try {
    return await importChunk()
  } catch (err) {
    throw new ConnectionError("Failed to load Telefunc's client code for this call: reload the page.", { cause: err })
  }
}
