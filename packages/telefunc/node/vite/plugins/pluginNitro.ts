export { pluginNitro }

import { mkdir, writeFile } from 'node:fs/promises'
import { createRequire } from 'node:module'
import path from 'node:path'
import { serverEntryVirtualId } from '@brillout/vite-plugin-server-entry/plugin'
import type { Plugin, ResolvedConfig, ViteBuilder } from 'vite'
import { assert } from '../../../utils/assert.js'
import { hasProp } from '../../../utils/hasProp.js'
import { toPosixPath } from '../../../utils/path.js'
import { getExtensions } from '../../shared/extensionImports.js'

type AnalogOptions = {
  ssr?: boolean
  workspaceRoot?: string
  additionalAPIDirs?: string[]
}

// Nitro runs the server of a Nuxt or Analog app, apart from Vite.
function pluginNitro(): Plugin[] {
  let analogPluginDir: string | undefined
  let pendingServerBuild: ViteBuilder | undefined
  return [
    {
      name: 'telefunc:pluginNitro',
      config: {
        order: 'pre',
        handler(config, { command }) {
          if (command !== 'build') return
          const options = getAnalogOptions(config.plugins)
          if (options) analogPluginDir = addAnalogPluginDir(options, config.root)
        },
      },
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
      buildApp: {
        order: 'pre',
        async handler(builder) {
          const { config } = builder
          if (!hasPlugin(config, '@analogjs/vite-plugin-nitro')) return
          if (getAnalogOptions(config.plugins)?.ssr === false) pendingServerBuild = builder
        },
      },
      buildStart() {
        // Analog builds the pages alongside the client when it prerenders routes.
        if (this.environment.name === 'ssr') pendingServerBuild = undefined
      },
      generateBundle: {
        async handler({ dir }, bundle) {
          const { name, config } = this.environment
          if (name === 'client' && pendingServerBuild) return buildAnalogServerEntry(pendingServerBuild)
          if (name !== 'ssr') return
          const analog = hasPlugin(config, '@analogjs/vite-plugin-nitro')
          if (!analog && !hasPlugin(config, 'nuxt:server-entry')) return
          const chunk = Object.values(bundle).find(
            (chunk) => chunk.type === 'chunk' && chunk.facadeModuleId === '\0' + serverEntryVirtualId,
          )
          if (chunk === undefined) return
          assert(dir)
          const entry = toPosixPath(path.resolve(dir, chunk.fileName))
          const source = getNitroPluginSource([entry, ...getExtensions(config.root).server])
          if (analog) {
            if (!analogPluginDir) return
            await mkdir(analogPluginDir, { recursive: true })
            return writeFile(path.join(analogPluginDir, 'telefunc.mjs'), source)
          }
          const nitro = getNitroOptions(config.root)
          if (nitro === undefined) return
          addNitroPlugin(nitro, source)
        },
      },
    },
  ]
}

async function buildAnalogServerEntry(builder: ViteBuilder) {
  const { ssr } = builder.environments
  assert(ssr)
  ssr.config.build.rolldownOptions.input = { entry: serverEntryVirtualId }
  await builder.build(ssr)
}

// Nitro drops imports used only for their side effects.
function getNitroPluginSource(modules: string[]) {
  const names = modules.map((_, i) => `module${i}`)
  const imports = modules.map((id, i) => `import * as ${names[i]} from ${JSON.stringify(id)};`)
  return [...imports, `export default () => [${names.join(', ')}]`].join('\n')
}

// Analog scans each additional API directory for Nitro plugins, relative to the workspace.
function addAnalogPluginDir(options: AnalogOptions, root = process.cwd()) {
  const workspace = options.workspaceRoot ?? process.cwd()
  const project = path.relative(workspace, root)
  const dir = path.join('dist', project, 'telefunc')
  options.additionalAPIDirs = [...(options.additionalAPIDirs ?? []), '/' + toPosixPath(dir)]
  return path.join(workspace, dir, 'plugins')
}

function getAnalogOptions(plugins: readonly unknown[] = []): AnalogOptions | undefined {
  for (const plugin of plugins.flat(Infinity)) {
    if (hasProp(plugin, 'api', 'object') && hasProp(plugin.api, 'analogOptions', 'object')) {
      return plugin.api.analogOptions
    }
  }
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
