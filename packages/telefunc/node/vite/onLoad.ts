export { onLoad }

import { assertIsNotBrowser } from '../../utils/assertIsNotBrowser.js'
import { version } from 'vite'
import { assertUsage } from '../../utils/assert.js'
import { isVersionMatch } from '../../utils/assertVersion.js'

function onLoad() {
  assertIsNotBrowser()
  assertUsage(isVersionMatch(version, '8.0.0'), `Telefunc needs Vite 8 or above, but you're using Vite ${version}.`)
}
