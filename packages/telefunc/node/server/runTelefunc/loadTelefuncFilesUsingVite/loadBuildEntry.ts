export { loadTelefuncFilesWithImportBuild }
export { setTelefuncLoaders }

import { getGlobalObject } from '../../../../utils/getGlobalObject.js'
import { assertManifest } from './assertManifest.js'

const globalObject = getGlobalObject<{
  loadTelefuncFiles?: LoadTelefuncFiles
}>('loadBuildEntry.ts', {})

type LoadTelefuncFiles = () => Promise<unknown>
type LoadManifest = () => Record<string, unknown>

function setTelefuncLoaders({
  loadTelefuncFiles,
  loadManifest,
}: {
  loadTelefuncFiles: LoadTelefuncFiles
  loadManifest: LoadManifest
}) {
  assertManifest(loadManifest())
  globalObject.loadTelefuncFiles = loadTelefuncFiles
}

async function loadTelefuncFilesWithImportBuild(): Promise<unknown> {
  if (!globalObject.loadTelefuncFiles) {
    return null
  }
  const moduleExports = await globalObject.loadTelefuncFiles()
  return moduleExports
}
