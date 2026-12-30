export { getServerEntryCode }

import { projectInfo } from '../../utils/projectInfo.js'

function getServerEntryCode(filesCode: string) {
  const manifest = { version: projectInfo.projectVersion }
  return [
    `import { setTelefuncLoaders } from 'telefunc/__internal/loadBuildEntry';`,
    filesCode,
    'setTelefuncLoaders({',
    '  loadTelefuncFiles: () => telefuncFiles,',
    `  loadManifest: () => (${JSON.stringify(manifest, null, 2)})`,
    '});',
    '',
  ].join('\n')
}
