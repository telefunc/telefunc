export { pluginServerSettings }

import type { Plugin } from 'vite'
import { assertUsage } from '../../../utils/assert.js'
import { getServerOnlySettings } from '../../server/serverConfig.js'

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
            `Set ${settings.join(', ')} in your server file, instead of your Vite config`,
          )
        },
      },
    },
  ]
}
