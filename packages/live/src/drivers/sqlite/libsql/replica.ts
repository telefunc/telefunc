export { catchUpThrough }

import { backoff } from '../../../util/backoff.js'

/** What brings an embedded replica (a file with a `syncUrl`) up to what other servers committed so far, through `sync`,
 *  the client's `sync()`: calls made while one runs share the next one. The client doesn't tell whether it is a
 *  replica: its first `sync()` does. */
function catchUpThrough(sync: () => Promise<unknown>): () => Promise<void> {
  let isReplica = true
  let running: Promise<void> | undefined
  let next: Promise<void> | undefined

  const syncUntilDone = async () => {
    for (let failures = 1; isReplica; failures++) {
      try {
        await sync()
        return
      } catch (err) {
        if (isFinal(err)) isReplica = false
        else await backoff(failures)
      }
    }
  }
  const start = () => {
    next = undefined
    running = syncUntilDone().finally(() => {
      running = undefined
    })
    return running
  }
  return async () => {
    if (!isReplica) return
    if (!running) return await start()
    next ??= running.then(start)
    await next
  }
}

/** Whether no later `sync()` can succeed: the file is no replica, or its client is closed. Any other failure may pass:
 *  the primary can't be reached, or a transaction holds the client's one connection. */
function isFinal(err: unknown): boolean {
  const { message, code } = err as { message: string; code?: string }
  return message.startsWith('SyncNotSupported') || code === 'CLIENT_CLOSED'
}
