export { fireAll, makeDisposer, replayToLateListener }
export type { ListenerOptions }

import { invokeChannelListener, untether, type Listeners } from 'telefunc/__internal'

/** A listener registration's options: aborting `signal` unregisters it, as
 *  its returned function does. */
type ListenerOptions = { signal?: AbortSignal }

/** A one-shot cleanup handle, run by the call, by `group`'s owner, or by `signal`'s
 *  abort; no action creates an already-terminal handle. A registration checks
 *  `signal.aborted` first: an aborted one registers nothing. */
function makeDisposer(dispose?: () => void, group?: Set<() => void>, signal?: AbortSignal): () => void {
  const token = () => {
    const current = dispose
    dispose = undefined
    group?.delete(token)
    signal?.removeEventListener('abort', token)
    untether(token)
    current?.()
  }
  if (dispose) {
    group?.add(token)
    signal?.addEventListener('abort', token, { once: true })
  } else untether(token)
  return token
}

/** Calls each of `listeners` with `args`, but one an earlier one removed. */
function fireAll<Args extends unknown[]>(
  listeners: Listeners<(...args: Args) => unknown> | null | undefined,
  args: Args,
  reportError: (error: unknown) => void,
): void {
  for (const { listener } of listeners?.list() ?? []) {
    if (listener) invokeChannelListener(listener, args, reportError)
  }
}

/** A listener added after the terminal event it listens for (a close, a leave) hears it
 *  at once, unless `signal` aborted; there is nothing left to unregister. */
function replayToLateListener<Args extends unknown[]>(
  cb: (...args: Args) => unknown,
  args: Args,
  options: ListenerOptions | undefined,
  reportError: (error: unknown) => void,
): () => void {
  if (!options?.signal?.aborted) invokeChannelListener(cb, args, reportError)
  return makeDisposer()
}
