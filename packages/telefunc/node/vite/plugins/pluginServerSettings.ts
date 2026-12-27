export { pluginServerSettings }

import type { Plugin } from 'vite'
import { assertUsage } from '../../../utils/assert.js'
import { getServerOnlySettings } from '../../server/serverConfig.js'

/** Stops a build that sets server settings, which the server would never get. */
function pluginServerSettings(): Plugin[] {
  return [
    {
      name: 'telefunc:pluginServerSettings',
      apply: 'build',
      configResolved: {
        handler() {
          const settings = getServerOnlySettings()
          assertUsage(
            settings.length === 0,
            `Set ${settings.join(', ')} in your server file, not in \`vite.config.js\`: the server doesn't get settings from the build`,
          )
        },
      },
    },
  ]
}
