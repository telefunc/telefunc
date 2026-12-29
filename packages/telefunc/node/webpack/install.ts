export { install }

import path, { resolve } from 'node:path'
import { assert } from '../../utils/assert.js'
import { config } from '../server/serverConfig.js'
import { getExtensions } from '../shared/extensionImports.js'
import { NODE_MODULES_RE, SCRIPT_FILE_RE, TELEFUNC_FILE_RE } from '../shared/fileSelectors.js'
import { closeCompiler } from '../shared/transformer/shields/compiler/compilers.js'
import { toPosixPath } from '../../utils/path.js'
import type { Compiler } from './types.js'
import { fileURLToPath } from 'node:url'
const __dirname_ = path.dirname(fileURLToPath(import.meta.url))
const loader = resolve(__dirname_, './loader.js')

function install<T extends any[]>(webpackConfig: { context?: string; module?: { rules?: T }; plugins?: any[] }) {
  const rules = webpackConfig.module?.rules
  assert(rules)
  // Webpack reuses a loader's output while its identity stays the same.
  const shield = config.shield ?? true
  const ident = 'telefunc-' + JSON.stringify(shield)
  rules.push({
    test: TELEFUNC_FILE_RE,
    use: [{ loader, options: { shield }, ident }],
  })
  // Webpack's default context is the current working directory
  const extensions = getExtensions(toPosixPath(webpackConfig.context ?? process.cwd()))
  if (extensions.client.length > 0 || extensions.server.length > 0) {
    // Adds the extension imports to the app's modules, once compiled to JavaScript
    rules.push({
      test: SCRIPT_FILE_RE,
      exclude: [NODE_MODULES_RE, TELEFUNC_FILE_RE],
      enforce: 'post',
      use: [{ loader }],
    })
  }
  webpackConfig.plugins ??= []
  webpackConfig.plugins.push({ apply: closeWithWebpack })
}

/** TypeScript would keep the build from ending. Nuxt 2, which uses webpack 4, ends it by force. */
function closeWithWebpack(compiler: Compiler) {
  compiler.hooks.shutdown?.tapPromise('telefunc', () => closeCompiler(toPosixPath(compiler.context)))
}
