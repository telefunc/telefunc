export default telefuncPlugin

import path from 'node:path'
import { fileURLToPath } from 'node:url'
import type { NextConfig } from 'next'
import { assertUsage } from '../../utils/assert.js'
import { install } from '../webpack/install.js'
import { addTurbopackRules } from './addTurbopackRules.js'
import { filesModule } from './writeFilesModule.js'
import pc from '@brillout/picocolors'

const directory = path.dirname(fileURLToPath(import.meta.url))
const filesLoader = path.join(directory, 'webpackFilesLoader.js')
const packageDir = path.join(directory, '../../..')

// We don't use the type `NextConfig` to avoid version mismatches
function telefuncPlugin<T>(nextConfig: T): T {
  const nextConfig_ = nextConfig as NextConfig
  const { serverExternalPackages, transpilePackages = [] } = nextConfig_
  assertUsage(
    !serverExternalPackages?.includes('telefunc'),
    "Remove 'telefunc' from serverExternalPackages in your Next.js config: Next.js needs to bundle Telefunc.",
  )
  return Object.assign({}, nextConfig, {
    turbopack: addTurbopackRules(nextConfig_.turbopack),
    // Without it, the Pages Router doesn't bundle Telefunc
    transpilePackages: [...transpilePackages, 'telefunc'],
    webpack: (config, options) => {
      install(config, `${pc.green(pc.bold(' ✓'))}`)
      config.module.rules.push({
        resource: path.join(packageDir, filesModule),
        use: [{ loader: filesLoader }],
      })
      if (typeof nextConfig_.webpack === 'function') {
        return nextConfig_.webpack(config, options)
      }
      return config
    },
  } as NextConfig)
}
