export { telefunc }

import type { BuilderContext } from '@angular-devkit/architect'
import type { BuildResult, Plugin, PluginBuild } from 'esbuild'
import { readFile } from 'node:fs/promises'
import { dirname } from 'node:path'
import { assert, assertUsage } from '../../utils/assert.js'
import { hasProp } from '../../utils/hasProp.js'
import { toPosixPath } from '../../utils/path.js'
import { addExtensionImports } from '../shared/addExtensionImports.js'
import { getExtensions } from '../shared/extensionImports.js'
import { TELEFUNC_SCRIPT_RE } from '../shared/fileSelectors.js'
import { closeCompiler } from '../shared/transformer/shields/compiler/compilers.js'
import { transformTelefuncFileClientSide } from '../shared/transformer/transformTelefuncFileClientSide.js'
import { transformTelefuncFileServerSide } from '../shared/transformer/transformTelefuncFileServerSide.js'
import { addServerEntry } from './serverEntry.js'

const TELEFUNC_IMPORT = /\.telefunc(\.[cm]?[jt]sx?)?$/

function telefunc(context: BuilderContext, isDev: boolean): Plugin {
  const root = toPosixPath(context.workspaceRoot)
  const extensions = getExtensions(root)
  const browserFiles = new Set<string>()
  const firstBrowserBuild = Promise.withResolvers<ReadonlySet<string>>()
  context.addTeardown(() => closeCompiler(root))

  async function setup(build: PluginBuild) {
    const options = build.initialOptions
    const server = options.platform !== 'browser'
    if (server) {
      // The HTTP server and the SSR app share one Telefunc runtime.
      if (options.packages !== 'external') {
        options.external ??= []
        options.external.push('telefunc', '@telefunc/*')
      }
      if (hasProp(options.entryPoints, 'server')) {
        await addServerEntry(build, context, isDev, firstBrowserBuild.promise)
      }
    } else {
      build.onStart(() => browserFiles.clear())
      // Angular starts the initial builds together and rebuilds the browser first.
      build.onEnd(() => firstBrowserBuild.resolve(browserFiles))
      build.onEnd(checkBrowserInputs)
    }

    if (extensions.client.length || extensions.server.length) {
      // Both createClient() and the generated stubs import Telefunc's runtime.
      build.onResolve({ filter: /^telefunc(\/.*)?$/ }, ({ path, importer, namespace }) => {
        if (namespace === 'telefunc-extensions') return
        const code = `export * from ${JSON.stringify(path)};`
        const result = addExtensionImports(code, toPosixPath(importer), extensions, server)
        if (result) return { path, namespace: 'telefunc-extensions', pluginData: result.code }
      })
      build.onLoad({ filter: /./, namespace: 'telefunc-extensions' }, ({ pluginData: contents }) => {
        return { contents, resolveDir: root }
      })
    }

    // Angular's own loader handles every path ending in .ts, even in a custom namespace.
    build.onResolve({ filter: TELEFUNC_IMPORT }, async ({ kind, resolveDir, path, pluginData }) => {
      if (pluginData === 'telefunc') return
      const result = await build.resolve(path, { resolveDir, kind, pluginData: 'telefunc' })
      if (result.errors.length) return { errors: result.errors }
      if (server === false) browserFiles.add(toPosixPath(result.path))
      return { path: result.path + '#telefunc', namespace: 'telefunc', pluginData: result.path }
    })

    build.onLoad({ filter: /./, namespace: 'telefunc' }, async ({ pluginData: file }) => {
      const id = toPosixPath(file)
      const source = await readFile(file, 'utf8')
      const watchFiles = [id]
      let contents
      if (server) {
        let addDependencies
        if (isDev) addDependencies = (files: string[]) => watchFiles.push(...files)
        const result = await transformTelefuncFileServerSide(source, id, { root, extensions, isDev, addDependencies })
        assert(result)
        result.map.sourcesContent = [source]
        contents = result.code + '\n//# sourceMappingURL=' + result.map.toUrl()
      } else {
        contents = transformTelefuncFileClientSide(source, id, root).code
      }
      return { contents, loader: 'ts', resolveDir: dirname(file), watchFiles }
    })
  }
  return { name: 'telefunc', setup }
}

// An alias can hide the .telefunc suffix from onResolve and put server code in the browser.
function checkBrowserInputs({ metafile }: BuildResult) {
  if (metafile === undefined) return
  for (const file of Object.keys(metafile.inputs)) {
    assertUsage(TELEFUNC_SCRIPT_RE.test(file) === false, `Import ${file} with its .telefunc suffix.`)
  }
}
