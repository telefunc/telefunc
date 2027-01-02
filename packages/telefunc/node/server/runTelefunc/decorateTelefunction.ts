export { decorateTelefunction }

import { assertTelefunction } from './assertTelefunction.js'
import { registerTelefunction } from './loadTelefuncFilesUsingRegistration.js'
import { getTelefunctionKey } from '../../../utils/getTelefunctionKey.js'
import { wrapTelefunction } from '../shield/callFromServer.js'
import { markHandled } from '../../../utils/markHandled.js'
import { isPromise } from '../../../utils/isPromise.js'
import { CHECKED_BY_TYPES, ValueShield, type CheckedByTypes } from '../shield/ValueShield.js'
import { getShieldedType, telefunctionShields, type FileTypes } from '../shield/telefunction.js'
import type { Telefunction } from '../types.js'

/** `types` is `false` if only the build knows that the checks are off. */
type TelefuncFile = { telefuncFilePath: string; appRootDir: string; types?: FileTypes | false }

/** Called once by each telefunc file, then for each of its exports. */
function decorateTelefunction({ telefuncFilePath, appRootDir, types }: TelefuncFile) {
  function decorate(exportName: string, exported: Telefunction) {
    assertTelefunction(exported, exportName, telefuncFilePath)
    if (typeof exported !== 'function') return exported
    const { handler, schemas } = telefunctionShields.get(exported) ?? { handler: exported }
    let ref
    if (types) ref = types.refs[exportName]
    const telefunction = wrapTelefunction({ handler, schemas, types, ref })
    Object.assign(telefunction, {
      _key: getTelefunctionKey(telefuncFilePath, exportName),
      _appRootDir: appRootDir,
    })
    registerTelefunction(telefunction, exportName, telefuncFilePath)
    return telefunction
  }

  decorate.check = (ref: number, telefunctionName: string, result: CheckedByTypes | Promise<CheckedByTypes>) => {
    function attach(value: CheckedByTypes) {
      const type = getShieldedType({ types, ref })
      if (type && value?.[CHECKED_BY_TYPES]) {
        const shield = new ValueShield({ telefunctionName, telefuncFilePath })
        shield.addType(type)
        value[CHECKED_BY_TYPES](shield)
      }
    }
    if (isPromise(result)) void markHandled(result.then(attach))
    else attach(result)
    return result
  }
  return decorate
}
