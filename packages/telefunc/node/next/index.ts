export default telefuncPlugin

import path from 'node:path'
import type { NextConfig } from 'next'
import { assertUsage } from '../../utils/assert.js'
import { install } from '../webpack/install.js'
import { addTurbopackRules } from './addTurbopackRules.js'
import { filesModule } from './writeFilesModule.js'

const filesLoader = path.join(import.meta.dirname, 'webpackFilesLoader.js')
const packageDir = path.join(import.meta.dirname, '../../..')

function telefuncPlugin<T>(nextConfig: T): T
function telefuncPlugin(nextConfig: NextConfig): NextConfig {
  assertUsage(
    typeof nextConfig !== 'function',
    'withTelefunc() expects the config object, not a function that returns it.',
  )
  const { serverExternalPackages, transpilePackages = [], rewrites } = nextConfig
  assertUsage(
    !serverExternalPackages?.includes('telefunc'),
    "Remove 'telefunc' from serverExternalPackages in your Next.js config: Next.js needs to bundle Telefunc.",
  )
  return {
    ...nextConfig,
    rewrites: () => addRewrite(rewrites),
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

/** The page calls `/_telefunc`, and Next.js ignores a folder whose name starts with `_`. */
async function addRewrite(rewrites: NextConfig['rewrites']) {
  const rewrite = { source: '/_telefunc', destination: '/api/telefunc' }
  const own = (await rewrites?.()) ?? []
  if (Array.isArray(own)) return [rewrite, ...own]
  const { afterFiles = [] } = own
  return { ...own, afterFiles: [rewrite, ...afterFiles] }
}
