export { loadTelefuncFilesWithImportBuild }
export { setTelefuncLoaders }

import { assert, assertUsage } from '../../../../utils/assert.js'
import { getGlobalObject } from '../../../../utils/getGlobalObject.js'
import { hasProp } from '../../../../utils/hasProp.js'
import { projectInfo } from '../../../../utils/projectInfo.js'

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
  const manifest = loadManifest()
  assert(hasProp(manifest, 'version', 'string'))
  assertUsage(
    manifest.version === projectInfo.projectVersion,
    `Re-build your app. (You are using \`telefunc@${projectInfo.projectVersion}\` while your build has been generated with a different version \`telefunc@${manifest.version}\`.)`,
  )
  globalObject.loadTelefuncFiles = loadTelefuncFiles
}

async function loadTelefuncFilesWithImportBuild(): Promise<unknown> {
  if (!globalObject.loadTelefuncFiles) {
    return null
  }
  const moduleExports = await globalObject.loadTelefuncFiles()
  return moduleExports
}
