export { pluginNuxt }

import { createRequire } from 'node:module'
import path from 'node:path'
import type { Plugin, ResolvedConfig } from 'vite'
import { getNitroPluginSource } from './getNitroPluginSource.js'

// Nitro runs the server of a Nuxt app, apart from Vite: it's told how to load the telefunctions.
function pluginNuxt(): Plugin[] {
  return [
    {
      name: 'telefunc:pluginNuxt',
      configureServer: {
        handler({ config }) {
          if (!hasPlugin(config, 'nuxt:vite-node-server')) return
          const nitro = getNitroOptions(config.root)
          if (nitro === undefined) return
          // Nitro plugins can't import #build aliases directly.
          nitro.virtual['#internal/telefunc-runner'] = nitro.virtual['#build/dist/server/runner.mjs']
          addNitroPlugin(nitro, devPlugin)
        },
      },
      writeBundle: {
        handler({ dir }, bundle) {
          const { name, config } = this.environment
          if (name !== 'ssr' || !hasPlugin(config, 'nuxt:server-entry')) return
          const source = getNitroPluginSource(dir, bundle, config.root)
          if (source === undefined) return
          const nitro = getNitroOptions(config.root)
          if (nitro === undefined) return
          addNitroPlugin(nitro, source)
        },
      },
    },
  ]
}

type NitroOptions = { virtual: Record<string, unknown>; plugins: string[] }

function getNitroOptions(root: string): NitroOptions | undefined {
  const { tryUseNitro } = createRequire(path.join(root, 'package.json'))('nuxt/kit')
  return tryUseNitro()?.options
}

function addNitroPlugin(nitro: NitroOptions, code: string): void {
  nitro.virtual['#internal/telefunc'] = code
  nitro.plugins.push('#internal/telefunc')
}

function hasPlugin(config: ResolvedConfig, name: string): boolean {
  return config.plugins.some((plugin) => plugin.name === name)
}

// The worker that Nitro runs in has the module runner of the pages, and no Vite dev server.
const devPlugin = `
import runner from '#internal/telefunc-runner'
import { viteNodeFetch } from '#vite-node'

export default () => {
  globalThis.__TELEFUNC__IS_NON_RUNNABLE_DEV = true
  globalThis.__TELEFUNC__DYNAMIC_IMPORT = async (id) => {
    const invalidates = await viteNodeFetch.getInvalidates()
    runner.moduleCache.invalidateDepTree(invalidates)
    return runner.executeId(id)
  }
}
`
