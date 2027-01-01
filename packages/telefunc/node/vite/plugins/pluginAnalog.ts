export { pluginAnalog }

import { mkdir, writeFile } from 'node:fs/promises'
import path from 'node:path'
import { serverEntryVirtualId } from '@brillout/vite-plugin-server-entry/plugin'
import type { Plugin, ViteBuilder } from 'vite'
import { assert } from '../../../utils/assert.js'
import { hasProp } from '../../../utils/hasProp.js'
import { toPosixPath } from '../../../utils/path.js'
import { getNitroPluginSource } from './getNitroPluginSource.js'

type AnalogOptions = { workspaceRoot?: string; additionalAPIDirs?: string[] }

function pluginAnalog(): Plugin[] {
  let nitroPluginDir: string | undefined
  let pendingServerBuild: ViteBuilder | undefined
  return [
    {
      name: 'telefunc:pluginAnalog',
      apply: 'build',
      config: {
        order: 'pre',
        handler(config) {
          const options = getAnalogOptions(config.plugins)
          if (options) nitroPluginDir = addNitroPluginDir(options, config.root)
        },
      },
      configResolved({ plugins }) {
        // Without its Nitro plugin, Analog builds no server.
        if (!plugins.some(({ name }) => name === '@analogjs/vite-plugin-nitro')) nitroPluginDir = undefined
      },
      buildApp: {
        order: 'pre',
        async handler(builder) {
          if (nitroPluginDir) pendingServerBuild = builder
        },
      },
      buildStart: {
        order: 'pre',
        handler() {
          // Analog starts the server build, if it needs one, together with the client's.
          if (this.environment.name === 'ssr') pendingServerBuild = undefined
        },
      },
      writeBundle: {
        async handler({ dir }, bundle) {
          const { name, config } = this.environment
          if (name === 'client' && pendingServerBuild) return buildServerEntry(pendingServerBuild)
          if (name !== 'ssr' || !nitroPluginDir) return
          const source = getNitroPluginSource(dir, bundle, config.root)
          if (source === undefined) return
          await mkdir(nitroPluginDir, { recursive: true })
          await writeFile(path.join(nitroPluginDir, 'telefunc.mjs'), source)
        },
      },
    },
  ]
}

async function buildServerEntry(builder: ViteBuilder) {
  const { ssr } = builder.environments
  assert(ssr)
  ssr.config.build.rolldownOptions.input = { entry: serverEntryVirtualId }
  await builder.build(ssr)
}

// Analog scans each additional API directory for Nitro plugins, relative to the workspace.
function addNitroPluginDir(options: AnalogOptions, root = process.cwd()) {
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
