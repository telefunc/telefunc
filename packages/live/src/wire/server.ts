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
    assertUsage(
      !live.isUntracked,
      typeof (globalThis as { Deno?: unknown }).Deno === 'object'
        ? 'Cannot return a `Live` whose `.live()` ran after an `await` on Deno: Telefunc does not use `AsyncLocalStorage` on Deno until https://github.com/denoland/deno/pull/37204 ships, so call `.live()` before any `await`.'
        : 'Cannot return a `Live` created outside a telefunction call.',
    )
    // The message carries nothing: its arrival is the signal.
    const stale = context.createChannel<never, undefined>()
    const stop = live.onStale(() => void stale.send(undefined))
    const data = live.send()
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
