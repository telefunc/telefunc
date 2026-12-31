export { pluginNitro }

import { createRequire } from 'node:module'
import path from 'node:path'
import { serverEntryVirtualId } from '@brillout/vite-plugin-server-entry/plugin'
import type { Plugin, ResolvedConfig, ViteBuilder } from 'vite'
import { assert } from '../../../utils/assert.js'
import { hasProp } from '../../../utils/hasProp.js'
import { toPosixPath } from '../../../utils/path.js'
import { getExtensions } from '../../shared/extensionImports.js'
import { TELEFUNC_FILE_RE, TELEFUNC_SCRIPT_RE } from '../../shared/fileSelectors.js'
import vitest from '../../angular/vitest.js'

const JSX_FILE_RE = /\.[jt]sx$/

type NitroPlugin = Plugin & { analog: { setup(context: AnalogContext): void } }

type AnalogContext = {
  registerTransformFilter(filter: (code: string, id: string) => boolean): void
}

type AnalogOptions = {
  ssr?: boolean
  workspaceRoot?: string
  ssrBuildDir?: string
  additionalAPIDirs?: string[]
}

// Nitro runs the server of a Nuxt or Analog app, apart from Vite.
function pluginNitro(): NitroPlugin[] {
  let pendingServerBuild: ViteBuilder | undefined
  return [
    {
      name: 'telefunc:pluginNitro',
      analog: {
        setup({ registerTransformFilter }) {
          // Angular would replace the browser stub with the server code it compiled from disk.
          registerTransformFilter((_, id) => TELEFUNC_FILE_RE.test(id) === false)
        },
      },
      config: {
        order: 'pre',
        handler(config, { command }) {
          const options = getAnalogOptions(config.plugins)
          if (options === undefined) return
          if (command === 'build') addAnalogPluginDir(options, config.root)
          return { oxc: { include: [TELEFUNC_SCRIPT_RE, JSX_FILE_RE] }, ...vitest }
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
      async buildApp(builder) {
        const { config } = builder
        if (hasPlugin(config, '@analogjs/vite-plugin-nitro') && getAnalogOptions(config.plugins)?.ssr === false) {
          pendingServerBuild = builder
        }
      },
      buildStart() {
        // Analog builds the pages alongside the client when it prerenders routes.
        if (this.environment.name === 'ssr') pendingServerBuild = undefined
      },
      generateBundle: {
        async handler({ dir }, bundle) {
          const { name, config } = this.environment
          if (name === 'client' && pendingServerBuild) {
            const { ssr } = pendingServerBuild.environments
            assert(ssr)
            ssr.config.build.rolldownOptions.input = { entry: serverEntryVirtualId }
            await pendingServerBuild.build(ssr)
          }
          if (name !== 'ssr') return
          const analog = hasPlugin(config, '@analogjs/vite-plugin-nitro')
          if (analog === false && hasPlugin(config, 'nuxt:server-entry') === false) return
          const chunk = Object.values(bundle).find(
            (chunk) => chunk.type === 'chunk' && chunk.facadeModuleId === '\0' + serverEntryVirtualId,
          )
          if (chunk === undefined) return
          assert(dir)
          const entry = toPosixPath(path.resolve(dir, chunk.fileName))
          const source = getNitroPluginSource([entry, ...getExtensions(config.root).server])
          if (analog) {
            this.emitFile({ type: 'asset', fileName: 'telefunc/plugins/telefunc.mjs', source })
            return
          }
          const nitro = getNitroOptions(config.root)
          if (nitro === undefined) return
          addNitroPlugin(nitro, source)
        },
      },
    },
  ]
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
  const ssr = options.ssrBuildDir ?? path.resolve(workspace, 'dist', project, 'ssr')
  const dir = '/' + toPosixPath(path.relative(workspace, ssr)) + '/telefunc'
  options.additionalAPIDirs ??= []
  options.additionalAPIDirs.push(dir)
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
