export { reviveWithDownloads }

import { assert } from '../../../../utils/assert.js'
import { Fifo } from '../../../../utils/Fifo.js'
import type { ResponseTag } from './registry.js'
import { isPendingValue, PendingValue } from './PendingValue.js'

type Settled = { ok: true; tag: ResponseTag; value: unknown } | { ok: false; err: unknown }

/** Revives `tags` into `replacements` with `revive`, or returns a `PendingValue` of `finish()` while files they hold
 *  download. A tag whose metadata holds a file still downloading revives once it is, so that its reviver gets the file as
 *  the app does. */
function reviveWithDownloads(
  tags: Iterable<ResponseTag>,
  replacements: Map<object, unknown>,
  revive: (tag: ResponseTag) => unknown,
  onResume: () => void,
  finish: () => unknown,
): PendingValue<unknown> | undefined {
  const downloading = new Map<ResponseTag, PendingValue<unknown>>()
  const isKnown = (tag: ResponseTag) => replacements.has(tag) && !isPendingValue(replacements.get(tag))
  /** The tags each tag's value is awaited by, and how many values each of those still awaits. */
  const dependents = new Map<ResponseTag, ResponseTag[]>()
  const awaitedCount = new Map<ResponseTag, number>()
  const reviveTag = (tag: ResponseTag) => {
    const value = revive(tag)
    replacements.set(tag, value)
    if (isPendingValue(value)) downloading.set(tag, value)
    else reviveDependents(tag)
  }
  const reviveDependents = (tag: ResponseTag) => {
    for (const dependent of dependents.get(tag) ?? []) {
      const count = awaitedCount.get(dependent)
      assert(count)
      awaitedCount.set(dependent, count - 1)
      if (count === 1) reviveTag(dependent)
    }
  }

  for (const tag of tags) {
    const awaited = tag.nested.filter((nested) => !isKnown(nested))
    if (awaited.length === 0) {
      reviveTag(tag)
      continue
    }
    awaitedCount.set(tag, awaited.length)
    for (const nested of awaited) {
      const list = dependents.get(nested)
      if (list) list.push(tag)
      else dependents.set(nested, [tag])
    }
  }
  if (downloading.size === 0) return
  // A waiting tag revives as soon as the files it holds download, and may start a download of its own.
  const reviveDownloaded = async () => {
    const settled = new Fifo<Settled>()
    let wake = () => {}
    const watch = async (tag: ResponseTag, file: PendingValue<unknown>) => {
      try {
        settled.push({ ok: true, tag, value: await file.promise })
      } catch (err) {
        settled.push({ ok: false, err })
      }
      wake()
    }
    let open = 0
    const watchDownloading = () => {
      for (const [tag, file] of downloading) void watch(tag, file)
      open += downloading.size
      downloading.clear()
    }
    watchDownloading()
    while (open > 0) {
      // A turn before each completed download: an abort the previous one queued stops it.
      if (settled.length > 0) await Promise.resolve()
      else await new Promise<void>((resolve) => (wake = resolve))
      const next = settled.shift()
      assert(next)
      if (!next.ok) throw next.err
      open--
      replacements.set(next.tag, next.value)
      onResume()
      reviveDependents(next.tag)
      watchDownloading()
    }
    return finish()
  }
  return new PendingValue(reviveDownloaded())
}
