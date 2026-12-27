export { assertManifest }

import { assertUsage, assert } from '../../../../utils/assert.js'
import { hasProp } from '../../../../utils/hasProp.js'
import { projectInfo } from '../../../../utils/projectInfo.js'

function assertManifest(manifest: Record<string, unknown>): void {
  assert(hasProp(manifest, 'version', 'string'))
  assertUsage(
    manifest.version === projectInfo.projectVersion,
    `Re-build your app. (You are using \`telefunc@${projectInfo.projectVersion}\` while your build has been generated with a different version \`telefunc@${manifest.version}\`.)`,
  )
}
