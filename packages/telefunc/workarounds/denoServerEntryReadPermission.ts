// Workaround: on Deno without `--allow-read`, `importServerProductionEntry({ tolerateDoesNotExist: true })` throws
// `NotCapable` as it looks for the optional `dist/server`, where it would answer that there is no build. An app without a
// build doesn't need to read it.
// TODO: remove once https://github.com/brillout/vite-plugin-server-entry/issues/46 is released.
export { importServerProductionEntrySafely }

import { importServerProductionEntry } from '@brillout/vite-plugin-server-entry/runtime'

/** `importServerProductionEntry({ tolerateDoesNotExist: true })`, answering `false` where Deno denies reading the build. */
async function importServerProductionEntrySafely(): Promise<null | boolean> {
  try {
    return await importServerProductionEntry({ tolerateDoesNotExist: true })
  } catch (err) {
    if (err instanceof Error && err.name === 'NotCapable') return false
    throw err
  }
}
