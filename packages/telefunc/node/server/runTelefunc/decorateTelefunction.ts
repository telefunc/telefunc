export { decorateTelefunction }

import { assertTelefunction } from './assertTelefunction.js'
import { registerTelefunction } from './loadTelefuncFilesUsingRegistration.js'
import { getTelefunctionKey } from '../../../utils/getTelefunctionKey.js'
import { wrapTelefunction } from '../shield/callFromServer.js'
import { telefunctionShields, type FileTypes } from '../shield/telefunction.js'
import type { Telefunction } from '../types.js'

/** One per telefunc file. The build passes `false` when only the build knows checks are off. */
function decorateTelefunction(telefuncFilePath: string, appRootDir: string, file?: FileTypes | false) {
  return (exportName: string, handler: Telefunction) => {
    assertTelefunction(handler, exportName, telefuncFilePath)
    if (typeof handler !== 'function') return handler
    const existing = telefunctionShields.get(handler)
    const shield = existing ?? { handler }
    shield.file = file
    if (file) shield.ref = file.refs[exportName]
    let telefunction = handler
    if (!existing) {
      telefunction = wrapTelefunction(shield)
      Object.defineProperty(telefunction, 'name', { value: handler.name || exportName })
    }
    Object.assign(telefunction, {
      _key: getTelefunctionKey(telefuncFilePath, exportName),
      _appRootDir: appRootDir,
    })
    registerTelefunction(telefunction, exportName, telefuncFilePath)
    return telefunction
  }
}
