export { firstAnswer, onReconnect, ON_RECONNECT }

import { NetworkError } from 'telefunc/client'
import { createDeferred } from 'telefunc/__internal'
import type { Live } from './live.js'

/** A `Live` in the browser calls back when its channel reconnects, whichever copy of this package made it. */
const ON_RECONNECT: unique symbol = Symbol.for('@telefunc/live/onReconnect')

type Reconnecting = { [ON_RECONNECT]?(callback: () => void, opts: { signal: AbortSignal }): void }

/** Calls `callback` when the channel of `live` reconnects, until `signal` aborts. */
function onReconnect(live: Live<unknown> & Reconnecting, callback: () => void, signal: AbortSignal): void {
  live[ON_RECONNECT]?.(callback, { signal })
}

/** What `call`, which fetches `live` again, returns. The channel of `live` reconnecting meanwhile, the connection the
 *  call went out on may have died without a word: it's made again beside the first, and the first answer ends the
 *  other. Two run at most: the first, and the last one made. Aborting `signal` ends both. */
async function firstAnswer<T>(
  call: (signal: AbortSignal) => Promise<T>,
  { live, signal }: { live: Live<unknown> | undefined; signal: AbortSignal },
): Promise<T> {
  const answer = createDeferred<T>()
  const running = new Set<AbortController>()
  const answered = new AbortController()

  const end = (ended: AbortController) => {
    running.delete(ended)
    ended.abort()
  }
  const settle = () => {
    answered.abort()
    for (const other of running) end(other)
  }
  const start = async () => {
    const own = new AbortController()
    running.add(own)
    signal.addEventListener('abort', () => own.abort(), { once: true })
    try {
      const value = await call(own.signal)
      if (!running.delete(own)) return
      answer.resolve(value)
    } catch (err) {
      if (!running.delete(own)) return
      // It got no answer: the other one still may.
      if (err instanceof NetworkError && running.size > 0) return
      answer.reject(err)
    }
    settle()
  }

  const startAgain = () => {
    const [, again] = running
    if (again) end(again)
    void start()
  }
  if (live) onReconnect(live, startAgain, answered.signal)
  void start()
  return await answer.promise
}
