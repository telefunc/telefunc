export { plugin as telefunc }
export default plugin

import { pluginTransformTelefuncFiles } from './plugins/pluginTransformTelefuncFiles.js'
import { pluginExtensions } from './plugins/pluginExtensions.js'
import { pluginDev } from './plugins/pluginDev.js'
import { pluginRetrieveDevServer } from './plugins/pluginRetrieveDevServer.js'
import { pluginDistPackageJsonFile } from './plugins/pluginDistPackageJsonFile.js'
import { pluginBuildEntry } from './plugins/pluginBuildEntry.js'
import { pluginPreview } from './plugins/pluginPreview.js'
import { pluginPrintShieldResult } from './plugins/pluginPrintShieldResult.js'
import { pluginVirtualFileEntry } from './plugins/pluginVirtualFileEntry.js'
import { pluginBundledEntry } from './plugins/pluginBundledEntry.js'
import { pluginServerSettings } from './plugins/pluginServerSettings.js'
import { assertUsage } from '../../utils/assert.js'
import type { Plugin } from 'vite'
import { pluginReplaceConstantsNonRunnableDev } from './plugins/non-runnable-dev/pluginReplaceConstantsNonRunnableDev.js'
import { onLoad } from './onLoad.js'
onLoad()

// Return as `any` to avoid Plugin type mismatches when there are multiple Vite versions installed
function plugin(): any {
  assertUsage(
    arguments.length === 0,
    [
      "`telefunc()` takes no settings: set `config` (`import { config } from 'telefunc'`) in your server file,",
      'but `config.shield` in your Vite config.',
      "If your dev server doesn't load your server file, also set `config.disableNamingConvention` in your Vite config.",
    ].join(' '),
  )

  const plugins: Plugin[] = [
    ...pluginVirtualFileEntry(),
    ...pluginBundledEntry(),
    ...pluginTransformTelefuncFiles(),
    ...pluginExtensions(),
    ...pluginDev(),
    ...pluginRetrieveDevServer(),
    ...pluginDistPackageJsonFile(),
    ...pluginBuildEntry(),
    ...pluginServerSettings(),
    ...pluginPreview(),
    ...pluginPrintShieldResult(),
    ...pluginReplaceConstantsNonRunnableDev(),
  ]
  return plugins
}
