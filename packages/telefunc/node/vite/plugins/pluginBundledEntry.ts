export { pluginBundledEntry }

import type { Plugin } from 'vite'
import { realpathSync } from 'node:fs'
import { join, resolve, sep } from 'node:path'
import { createRequire } from 'node:module'
import { assert } from '../../../utils/assert.js'
import { escapeRegex } from '../../../utils/escapeRegex.js'
import { isDevCheck } from '../../../utils/isDev.js'
import { getMagicString } from '../../shared/getMagicString.js'
import { getExtensions } from '../../shared/extensionImports.js'
import { DYNAMIC_IMPORT, IS_NON_RUNNABLE_DEV } from './non-runnable-dev/pluginReplaceConstantsNonRunnableDev.js'
import { getServerProductionEntryCode } from './pluginBuildEntry.js'

// Imported by importBundledEntry() where Vite bundles Telefunc (loadTelefuncFilesUsingVite.ts)
const IS_BUNDLED = 'globalThis.__TELEFUNC__IS_BUNDLED'
const VIRTUAL_FILE_BUNDLED_ENTRY_ID = 'virtual:vite:telefunc:bundled-entry'
const resolvedId = '\0' + VIRTUAL_FILE_BUNDLED_ENTRY_ID

declare global {
  var __TELEFUNC__IS_BUNDLED: undefined | true
}

function pluginBundledEntry(): Plugin[] {
  let root: string
  let isDev: boolean
  let specifiers: string[] = []
  let hasNitroSsr = false
  let ssrEntry: string | undefined
  let ssrBundle: string | undefined
  return [
    {
      name: 'telefunc:pluginBundledEntry',
      config: {
        order: 'post',
        handler(config, configEnv) {
          root = resolve(config.root ?? process.cwd())
          isDev = isDevCheck(configEnv)
          specifiers = getExtensions(root).server
          hasNitroSsr = Boolean(config.environments?.nitro && config.environments.ssr)
          // Nitro expects a single entry for each service.
          if (hasNitroSsr && !isDev) {
            const vitePluginServerEntry = { disableAutoImport: true, disableServerEntryEmit: true }
            Object.assign(config, { vitePluginServerEntry })
          }
        },
      },
      configEnvironment: {
        // After @cloudflare/vite-plugin's, which makes its Worker's
        // environment bundle every dependency.
        order: 'post',
        handler(name, config) {
          if (name === 'client' || config.consumer === 'client') return
          if (config.resolve?.noExternal !== true) {
            // Nitro routes and SSR middleware both need Vite's runner to load telefunctions before the first render.
            if (isDev && (name === 'nitro' || (hasNitroSsr && name === 'ssr'))) {
              return { resolve: { noExternal: ['telefunc', /^@telefunc\//] } }
            }
            return
          }
          // In the Worker's first optimizer run: a dependency found later reloads the
          // Worker, which runs the entries again. A linked package isn't pre-bundled, as
          // Vite does for those it finds, else it'd load twice.
          const include = ['telefunc', ...specifiers].filter((specifier) => isInNodeModules(root, specifier))
          return { optimizeDeps: { include, entries: ['**/*.telefunc.{js,ts,mjs,mts,jsx,tsx}'] } }
        },
      },
      transform: {
        // Runs only where Vite bundles Telefunc; by content, as Vite's
        // optimizer names its own chunks in dev
        filter: { code: { include: IS_BUNDLED } },
        handler(code, id) {
          const { magicString, getMagicStringResult } = getMagicString(code, id)
          magicString.replaceAll(IS_BUNDLED, JSON.stringify(true))
          let dynamicImport = 'import'
          if (hasNitroSsr && this.environment.name === 'nitro') {
            if (isDev) {
              // Use the page's runner even when an RPC arrives before the first render.
              // https://github.com/vitejs/vite-plugin-react/tree/main/packages/plugin-rsc#global-api
              dynamicImport = "globalThis.__VITE_ENVIRONMENT_RUNNER_IMPORT__.bind(null, 'ssr')"
            } else {
              // Skip the dev-only import so Nitro doesn't bundle the app twice.
              magicString.replaceAll(IS_NON_RUNNABLE_DEV, 'false')
            }
          }
          magicString.replaceAll(DYNAMIC_IMPORT, dynamicImport)
          return getMagicStringResult()
        },
      },
      resolveId: {
        filter: { id: new RegExp(`^${escapeRegex(VIRTUAL_FILE_BUNDLED_ENTRY_ID)}$`) },
        handler() {
          if (this.environment.name === 'nitro' && ssrBundle) return ssrBundle
          return resolvedId
        },
      },
      load: {
        filter: { id: new RegExp(`^${escapeRegex(resolvedId)}$`) },
        handler() {
          // Each extension's server entry, so that a Cloudflare Worker runs
          // it before a Durable Object's first call
          const imports = specifiers.map((specifier) => `import ${JSON.stringify(specifier)};\n`).join('')
          // Only Telefunc's part of the server entry, in builds: other
          // parts (e.g. Vike's) load the app's server
          if (isDev) return imports
          return imports + getServerProductionEntryCode()
        },
      },
    },
    {
      name: 'telefunc:pluginBundledEntry:ssr',
      applyToEnvironment: (env) => hasNitroSsr && env.name === 'ssr',
      apply: 'build',
      // A framework can emit additional entries, including CSS. Only change the service entry.
      async buildStart() {
        const { input } = this.environment.config.build.rolldownOptions
        let entry: string | undefined
        if (typeof input === 'string') entry = input
        else if (Array.isArray(input)) entry = input[0]
        else entry = input?.index
        if (entry) ssrEntry = (await this.resolve(entry))?.id
      },
      // Both the page and its telefunctions must see the same modules.
      transform(code, id) {
        if (id !== ssrEntry) return
        const { magicString, getMagicStringResult } = getMagicString(code, id)
        magicString.append(`\nimport '${VIRTUAL_FILE_BUNDLED_ENTRY_ID}';`)
        return getMagicStringResult()
      },
      writeBundle({ dir }, bundle) {
        for (const chunk of Object.values(bundle)) {
          if (chunk.type !== 'chunk' || !Object.hasOwn(chunk.modules, resolvedId)) continue
          assert(dir)
          ssrBundle = resolve(dir, chunk.fileName)
        }
      },
    },
  ]
}

function isInNodeModules(root: string, specifier: string): boolean {
  try {
    const resolved = realpathSync(createRequire(join(root, 'package.json')).resolve(specifier))
    return resolved.split(sep).includes('node_modules')
  } catch {
    return false
  }
}
