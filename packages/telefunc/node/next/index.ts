export default telefuncPlugin

import path from 'node:path'
import { fileURLToPath } from 'node:url'
import type { NextConfig } from 'next'
import { install, NODE_MODULES_RE, SCRIPT_FILE_RE } from '../webpack/install.js'
import { addTurbopackRules } from './addTurbopackRules.js'
import pc from '@brillout/picocolors'

const webpackLoader = path.join(path.dirname(fileURLToPath(import.meta.url)), 'webpackLoader.js')

// We don't use the type `NextConfig` to avoid version mismatches
function telefuncPlugin<T>(nextConfig: T): T {
  const nextConfig_ = nextConfig as NextConfig
  return Object.assign({}, nextConfig, {
    turbopack: addTurbopackRules(nextConfig_.turbopack),
    webpack: (config, options) => {
      install(config, `${pc.green(pc.bold(' ✓'))}`)
      if (options.isServer) {
        config.module.rules.push({
          test: SCRIPT_FILE_RE,
          exclude: NODE_MODULES_RE,
          use: [{ loader: webpackLoader }],
        })
      }
      if (typeof nextConfig_.webpack === 'function') {
        return nextConfig_.webpack(config, options)
      }
      return config
    },
  } as NextConfig)
}
