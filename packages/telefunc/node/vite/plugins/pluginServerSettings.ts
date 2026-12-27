export { pluginServerSettings }

import type { DevEnvironment, Plugin } from 'vite'
import { assertUsage } from '../../../utils/assert.js'
import { isRunnableDevEnvironment } from '../../../utils/isRunnableDevEnvironment.js'
import { getServerOnlySettings } from '../../server/serverConfig.js'

function pluginServerSettings(): Plugin[] {
  return [
    {
      name: 'telefunc:pluginServerSettings:build',
      apply: 'build',
      configResolved: {
        handler: assertNoServerSettings,
      },
    },
    {
      name: 'telefunc:pluginServerSettings:dev',
      apply: 'serve',
      configureServer: {
        handler({ environments }) {
          // A server that runs inside Vite's process sees them
          if (Object.values(environments).every(runsInVite)) return
          assertNoServerSettings()
        },
      },
    },
  ]
}

function runsInVite(environment: DevEnvironment): boolean {
  return environment.config.consumer === 'client' || isRunnableDevEnvironment(environment)
}

function assertNoServerSettings(): void {
  const settings = getServerOnlySettings()
  assertUsage(settings.length === 0, `Set ${settings.join(', ')} in your server file, instead of your Vite config`)
}
