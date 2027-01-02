export { transformTelefuncFileClientSide }

import { getExportList } from './getExportList.js'
import { transformTelefuncFileClientSideSync } from './transformTelefuncFileClientSideSync.js'

function transformTelefuncFileClientSide(src: string, id: string, appRootDir: string) {
  const exportList = getExportList(src, id)
  const exportNames = exportList.map((e) => e.exportName)
  return transformTelefuncFileClientSideSync(id, appRootDir, exportNames)
}
