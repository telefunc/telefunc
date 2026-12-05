export { gcTracked }

/** How many values a GcRegistry (utils/GcRegistry.ts) waits on: this realm's, the page's or the server's, or on Cloudflare
 *  the one of the Durable Object `owner` (serve/cloudflare.ts). */
function gcTracked(owner?: object): number {
  if (owner) return (owner as { gcRegistry: { entries: Set<unknown> } }).gcRegistry.entries.size
  const globalObjects = (globalThis as { _telefunc?: Record<string, { gcRegistry: { entries: Set<unknown> } }> })
    ._telefunc
  return globalObjects?.['utils/GcRegistry.ts']?.gcRegistry.entries.size ?? 0
}
