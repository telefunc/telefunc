export default telefuncPlugin

import type { NextConfig } from 'next'
import { install } from '../webpack/install.js'

// We don't use the type `NextConfig` to avoid version mismatches
function telefuncPlugin<T>(nextConfig: T): T {
  return Object.assign({}, nextConfig, {
    webpack: (config, options) => {
      install(config)
      const nextConfig_ = nextConfig as NextConfig
      if (typeof nextConfig_.webpack === 'function') {
        return nextConfig_.webpack(config, options)
      }
      return config
    },
  } as NextConfig)
}
