import type { Live } from '../index.js'
import { readLive } from '../engine/liveQuery.js'
import { LIVE, type LiveCell } from '../live/live.js'
import { assert } from '../util/assert.js'
import { inRequest } from './requestStore.js'

type Sent<T> = {
  /** The value the response sent. */
  sent: T
  /** How many stale signals it got since. */
  stale: () => number
  /** The client lets go of it. */
  release: () => void
}

/** Runs `read` in `.live()`, in a telefunction call whose response sends the result. */
export function liveRead<T>(read: () => Promise<T>): Promise<Sent<T>> {
  return sendLive(() => readLive(read, 'the spec'))
}

/** Runs `telefunction` in a telefunction call whose response sends the `Live` it returns. */
export async function sendLive<T>(telefunction: () => Promise<Live<T>>): Promise<Sent<T>> {
  const live = await inRequest(telefunction)
  assert(isCell(live))
  let stale = 0
  live.onStale(() => stale++)
  return { sent: live.send(), stale: () => stale, release: () => live.release() }
}

/** How many stale signals `read`, run in `.live()`, gets from now on. */
export async function staleSignals(read: () => Promise<unknown>): Promise<() => number> {
  const { stale } = await liveRead(read)
  return stale
}

/** Waits for the stale signals of the writes before it. */
export function settled(): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, 50))
}

/** A `Live` of any copy of this package: an ORM's entry, imported by its name, is the built one. */
function isCell<T>(live: Live<T>): live is LiveCell<T> {
  return LIVE in live
}
