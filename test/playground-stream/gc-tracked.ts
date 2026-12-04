export { gcTracked }

/** How many values the GcRegistry of this realm, the page's or the server's (utils/GcRegistry.ts), waits on. */
function gcTracked(): number {
  const globalObjects = (globalThis as { _telefunc?: Record<string, { gcRegistry: { entries: Set<unknown> } }> })
    ._telefunc
  return globalObjects?.['utils/GcRegistry.ts']?.gcRegistry.entries.size ?? 0
}
