// The server half of the wire: a `Live` in a telefunction's result is sent as its snapshot plus a channel that says
// when it went stale. Registered when `@telefunc/live` is imported, which telefunc does for every `.telefunc` file.

import { config } from 'telefunc'
import { isObject } from 'telefunc/__internal'
import type { ReplacerType, ServerReplacerContext, TypeContract } from 'telefunc'
import { assertUsage } from '../util/assert.js'
import { LIVE, type LiveCell } from '../live/live.js'
import { EXTENSION_NAME, LIVE_PREFIX } from './shared.js'

type LiveContract = TypeContract<LiveCell<unknown>, unknown, { data: unknown; channelId: string }>

const liveReplacer: ReplacerType<LiveContract, ServerReplacerContext> = {
  prefix: LIVE_PREFIX,
  detect: (value): value is LiveCell<unknown> => isObject(value) && LIVE in value,
  replace(live, context) {
    assertUsage(
      context.isRoot,
      'A telefunction returns a `Live` itself, not inside another value: to return more, combine the values with `derived()`, e.g. `return derived(() => ({ todos: todos.data, user }))`.',
    )
    assertUsage(!live.isUntracked, 'Cannot return a `Live` created outside a telefunction call.')
    // Before the channel: a `Live` whose tables can't be listened to throws, and the call fails.
    const data = live.send()
    // The message carries nothing: its arrival is the signal.
    const stale = context.createChannel<never, undefined>()
    const stop = live.onStale(() => void stale.send(undefined))
    stale.onClose(() => {
      stop()
      live.release()
    })
    return {
      metadata: { data, channelId: stale.id },
      close: async () => {
        await stale.close()
      },
      abort: (abortError) => stale.abort(abortError.abortValue),
    }
  },
}

// A second copy of this package (two versions installed) must not register twice.
if (!config.extensions.some((extension) => extension.name === EXTENSION_NAME))
  config.extensions.push({
    name: EXTENSION_NAME,
    responseTypes: [liveReplacer as ReplacerType<TypeContract, ServerReplacerContext>],
  })
