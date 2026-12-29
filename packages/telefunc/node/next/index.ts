export default telefuncPlugin

import path from 'node:path'
import { fileURLToPath } from 'node:url'
import type { NextConfig } from 'next'
import { assertUsage } from '../../utils/assert.js'
import { install } from '../webpack/install.js'
import { addTurbopackRules } from './addTurbopackRules.js'
import { filesModule } from './writeFilesModule.js'

const directory = path.dirname(fileURLToPath(import.meta.url))
const filesLoader = path.join(directory, 'webpackFilesLoader.js')
const packageDir = path.join(directory, '../../..')

function telefuncPlugin<T>(nextConfig: T): T
function telefuncPlugin(nextConfig: NextConfig): NextConfig {
  assertUsage(
    typeof nextConfig !== 'function',
    'withTelefunc() expects the config object, not a function that returns it.',
  )
  const { serverExternalPackages, transpilePackages = [] } = nextConfig
  assertUsage(
    !serverExternalPackages?.includes('telefunc'),
    "Remove 'telefunc' from serverExternalPackages in your Next.js config: Next.js needs to bundle Telefunc.",
  )
  return {
    ...nextConfig,
    turbopack: addTurbopackRules(nextConfig.turbopack),
    // Without it, the Pages Router doesn't bundle Telefunc
    transpilePackages: [...transpilePackages, 'telefunc'],
    webpack: (config, options) => {
      install(config)
      config.module.rules.push({
        resource: path.join(packageDir, filesModule),
        use: [{ loader: filesLoader }],
      })
      if (typeof nextConfig.webpack === 'function') {
        return nextConfig.webpack(config, options)
      }
      return config
    },
  }
}
