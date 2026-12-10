export { reviveWithDownloads }

import { assert } from '../../../../utils/assert.js'
import { createDeferred } from '../../../../utils/createDeferred.js'
import type { ResponseTag } from './registry.js'
import { isPendingValue, PendingValue } from './PendingValue.js'

/** Revives `tags` into `replacements` with `revive`, or returns a `PendingValue` of `finish()` while files they hold
 *  download. A tag whose metadata holds a file still downloading revives once it is, so that its reviver gets the file as
 *  the app does. */
function reviveWithDownloads(
  tags: Iterable<ResponseTag>,
  replacements: Map<object, unknown>,
  { revive, onResume, finish }: { revive: (tag: ResponseTag) => unknown; onResume: () => void; finish: () => unknown },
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
  const done = createDeferred<unknown>()
  let remaining = 0
  let failed = false
  const watch = async (tag: ResponseTag, file: PendingValue<unknown>) => {
    try {
      const value = await file.promise
      // The first failure ends the revival: nothing revives after it.
      if (failed) return
      replacements.set(tag, value)
      onResume()
      reviveDependents(tag)
      watchDownloading()
      if (--remaining === 0) done.resolve(finish())
    } catch (err) {
      failed = true
      done.reject(err)
    }
  }
  const watchDownloading = () => {
    remaining += downloading.size
    for (const [tag, file] of downloading) void watch(tag, file)
    downloading.clear()
  }
  watchDownloading()
  return new PendingValue(done.promise)
}
