export { pluginServerSettings }

import type { DevEnvironment, Plugin } from 'vite'
import { assertUsage } from '../../../utils/assert.js'
import { isRunnableDevEnvironment } from '../../../utils/isRunnableDevEnvironment.js'
import { getServerSettings } from '../../server/serverConfig.js'

function pluginServerSettings(): Plugin[] {
  return [
    {
      name: 'telefunc:pluginServerSettings:build',
      apply: 'build',
      // After `configResolved()`, where another plugin may set them
      buildStart: {
        handler() {
          // A production server doesn't read it
          assertNotSet(getServerSettings().filter((name) => name !== 'disableNamingConvention'))
        },
      },
    },
    {
      name: 'telefunc:pluginServerSettings:dev',
      apply: 'serve',
      configureServer: {
        handler({ environments }) {
          // A server that runs inside Vite's process sees them
          if (Object.values(environments).every(runsInVite)) return
          assertNotSet(getServerSettings())
        },
      },
    },
  ]
}

function runsInVite(environment: DevEnvironment): boolean {
  return environment.config.consumer === 'client' || isRunnableDevEnvironment(environment)
}

function assertNotSet(settings: string[]): void {
  const names = settings.map((name) => `config.${name}`).join(', ')
  assertUsage(settings.length === 0, `Set ${names} in your server file, instead of your Vite config`)
}
