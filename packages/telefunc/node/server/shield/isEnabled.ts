export { isEnabled }

import { isProduction } from '../../../utils/isProduction.js'
import { isShieldEnabled } from '../serverConfig.js'

/** Asked at each call: the server file can set it after a telefunc file was loaded. */
function isEnabled(): boolean {
  return isShieldEnabled(!isProduction())
}
