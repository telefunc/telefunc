export { install }

import path, { resolve } from 'node:path'
import { getExtensions } from '../shared/extensionImports.js'
import { closeCompiler } from '../shared/transformer/shields/compiler/compilers.js'
import { toPosixPath } from '../../utils/path.js'
import type { Compiler } from './types.js'
import { fileURLToPath } from 'node:url'
const __dirname_ = path.dirname(fileURLToPath(import.meta.url))
const loader = resolve(__dirname_, './loader.js')

function install<T extends any[]>(config: { context?: string; module?: { rules?: T }; plugins?: any[] }) {
  config.module!.rules!.push({
    test: /\.telefunc\./,
    use: [{ loader }],
  })
  // Webpack's default context is the current working directory
  const extensions = getExtensions(toPosixPath(config.context ?? process.cwd()))
  if (extensions.client.length > 0 || extensions.server.length > 0) {
    // Adds the extension imports to the app's modules, once compiled to JavaScript
    config.module!.rules!.push({
      test: /\.[cm]?[jt]sx?$/,
      exclude: [/node_modules/, /\.telefunc\./],
      enforce: 'post',
      use: [{ loader }],
    })
  }
  config.plugins ??= []
  config.plugins.push({ apply: closeWithWebpack })
}

/** TypeScript would keep the build from ending. Nuxt 2, which uses webpack 4, ends it by force. */
function closeWithWebpack(compiler: Compiler) {
  compiler.hooks.shutdown?.tapPromise('telefunc', () => closeCompiler(toPosixPath(compiler.context)))
}
