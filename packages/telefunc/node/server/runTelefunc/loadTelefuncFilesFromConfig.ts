export { loadTelefuncFilesFromConfig }

import { assert, assertUsage } from '../../../utils/assert.js'
import { isTelefuncFilePath } from '../../../utils/isTelefuncFilePath.js'
import { assertPosixPath } from '../../../utils/path.js'
import type { TelefuncFiles } from '../types.js'
import { import_ } from '@brillout/import'
import pc from '@brillout/picocolors'
import { getServerConfig } from '../serverConfig.js'
import { toFileKey } from '../../../utils/toFileKey.js'

async function loadTelefuncFilesFromConfig(runContext: {
  telefuncFilePath: string
}): Promise<{ telefuncFilesLoaded: TelefuncFiles; telefuncFilesAll: string[] }> {
  const { root, telefuncFiles } = getServerConfig()
  assertUsage(
    root,
    `You need to set ${pc.cyan('config.root')} to be able to use ${pc.cyan(
      'config.telefuncFiles',
    )}, see https://telefunc.com/root`,
  )
  assert(telefuncFiles)
  assertPosixPath(root)
  const telefuncFilesLoaded: TelefuncFiles = {}
  const telefuncFilesAll: string[] = []
  await Promise.all(
    telefuncFiles.map(async (telefuncFilePathAbsolute) => {
      const telefuncFilePath = toFileKey(telefuncFilePathAbsolute, root)
      telefuncFilesAll.push(telefuncFilePath)
      assert(isTelefuncFilePath(runContext.telefuncFilePath))
      assert(isTelefuncFilePath(telefuncFilePath))
      if (telefuncFilePath !== runContext.telefuncFilePath) {
        return
      }
      const telefunctions: any = await import_(telefuncFilePathAbsolute)
      telefuncFilesLoaded[telefuncFilePath] = telefunctions
    }),
  )
  return { telefuncFilesLoaded, telefuncFilesAll }
}
