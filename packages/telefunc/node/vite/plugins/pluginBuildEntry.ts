export { pluginBuildEntry }
export { getServerProductionEntryCode }

import { serverProductionEntryPlugin } from '@brillout/vite-plugin-server-entry/plugin'
import type { Plugin } from 'vite'
import { getServerEntryCode } from '../../shared/getServerEntryCode.js'
import { projectInfo } from '../../../utils/projectInfo.js'
import { VIRTUAL_FILE_ENTRY_ID } from './pluginVirtualFileEntry/VIRTUAL_FILE_ENTRY_ID.js'

function pluginBuildEntry(): Plugin[] {
  return [
    ...serverProductionEntryPlugin({
      getServerProductionEntry: () => {
        return getServerProductionEntryCode()
      },
      libraryName: projectInfo.projectName,
    }),
  ]
}

function getServerProductionEntryCode() {
  return getServerEntryCode(`import * as telefuncFiles from '${VIRTUAL_FILE_ENTRY_ID}';`)
}
