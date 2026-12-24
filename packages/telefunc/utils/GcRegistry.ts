export { GcRegistry, getGcRegistry, getRequestGcRegistry }

import { getGlobalObject } from './getGlobalObject.js'
import { isCloudflareWorkers } from './isCloudflareWorkers.js'
import { unrefTimer } from './unrefTimer.js'

type CloseFn = () => void | Promise<void>

type Entry = {
  ref: WeakRef<object>
  close: CloseFn
  cleaned: boolean
}

/**
 * GC-tracked cleanup with two reclaim paths:
 *
 * 1. **FinalizationRegistry** — primary path. Fires when the engine notices the
 *    target is unreachable. Timing is engine-defined and can be deferred
 *    indefinitely (especially for ephemeron cycles or under low GC pressure).
 *
 * 2. **Periodic WeakRef scan** — fallback. Walks all entries on a fixed
 *    interval, calls `deref()` on each, and fires cleanup if the WeakRef has
 *    been collected but the FinalizationRegistry callback hasn't run yet.
 *
 * Both paths funnel into the same idempotent `fireCleanup`, so neither double-runs.
 *
 * The scan timer runs **only while entries are tracked** — it starts on the first
 * `register()` and stops once the set empties. So a single shared instance keeps no
 * timer when idle.
 */
class GcRegistry {
  private finalReg: FinalizationRegistry<Entry> | null
  private entries = new Set<Entry>()
  /** Called as the page leaves for good, not where the back/forward cache keeps it. */
  readonly onPageLeave = new Set<() => void>()
  private scanTimer: ReturnType<typeof setInterval> | null = null

  constructor(private readonly periodicScanMs = 5000) {
    // Cloudflare Workers run a cleanup callback outside of any request, where it can't do the I/O a close does: there,
    // the scan alone cleans up (https://developers.cloudflare.com/workers/configuration/compatibility-flags/#enable-finalizationregistry-and-weakref).
    this.finalReg = isCloudflareWorkers() ? null : new FinalizationRegistry<Entry>((entry) => this.fireCleanup(entry))
  }

  /** Returns what forgets `target` without closing it, once nothing is left for `close` to do. */
  register(target: object, close: CloseFn): () => void {
    const entry: Entry = { ref: new WeakRef(target), close, cleaned: false }
    this.entries.add(entry)
    // Pass `entry` as both held value and unregister token so we can deregister
    // from inside fireCleanup without keeping a separate token map.
    this.finalReg?.register(target, entry, entry)
    if (!this.scanTimer) this.scanTimer = unrefTimer(setInterval(() => this.scan(), this.periodicScanMs))
    return () => this.forget(entry)
  }

  forgetAll(): void {
    for (const entry of this.entries) this.forget(entry)
  }

  private scan(): void {
    for (const entry of this.entries) {
      if (entry.ref.deref() === undefined) this.fireCleanup(entry)
    }
    this.stopScanIfIdle()
  }

  private fireCleanup(entry: Entry): void {
    if (entry.cleaned) return
    this.forget(entry)
    try {
      void entry.close()
    } catch {
      // Cleanup errors are swallowed — there's no caller to surface them to,
      // and a throw here would break other entries' cleanup in the same scan.
    }
  }

  private forget(entry: Entry): void {
    if (entry.cleaned) return
    entry.cleaned = true
    this.entries.delete(entry)
    this.finalReg?.unregister(entry)
    this.stopScanIfIdle()
  }

  private stopScanIfIdle(): void {
    if (this.scanTimer && this.entries.size === 0) {
      clearInterval(this.scanTimer)
      this.scanTimer = null
    }
  }
}

/** The realm's one registry, which every copy of Telefunc in the same JavaScript realm shares. */
function getGcRegistry(): GcRegistry {
  return getGlobalObject('utils/GcRegistry.ts', () => {
    const gcRegistry = new GcRegistry()
    // Unregister finalizers on unload: Chromium can run them after navigation, where clearTimeout() hits the next page's timers.
    globalThis.addEventListener?.('pagehide', (event) => {
      if (event.persisted) return
      for (const leave of gcRegistry.onPageLeave) leave()
      gcRegistry.forgetAll()
    })
    return { gcRegistry }
  }).gcRegistry
}

function getRequestGcRegistry(): GcRegistry {
  // A Worker can't clean up a request's values in another request.
  return isCloudflareWorkers() ? new GcRegistry() : getGcRegistry()
}
