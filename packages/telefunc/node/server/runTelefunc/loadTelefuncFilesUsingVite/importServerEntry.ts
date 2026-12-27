export { importServerEntry }

/** Imports the server entry of the app's build where `@brillout/vite-plugin-server-entry` finds it. Without one, answers
 *  `false` or throws its usage error. */
async function importServerEntry(options: { tolerateDoesNotExist: boolean }): Promise<null | boolean> {
  // Bun and webpack can define `SSR` as well, but beside `NODE_ENV`
  const isBundledByVite = import.meta.env && import.meta.env.SSR === true && import.meta.env.NODE_ENV === undefined
  // Vite's bundle has the app's own entry already. A monorepo's apps share the one found here: it can be another app's.
  if (isBundledByVite) return false
  const { importServerProductionEntry } = await import('@brillout/vite-plugin-server-entry/runtime')
  return importServerProductionEntry(options)
}
