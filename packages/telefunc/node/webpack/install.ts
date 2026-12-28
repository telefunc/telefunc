export { install }
export { SCRIPT_FILE_RE, TELEFUNC_FILE_RE, TELEFUNC_SCRIPT_RE, NODE_MODULES_RE }

import path, { resolve } from 'node:path'
import { logResult } from '../shared/transformer/generateShield/generateShield.js'
import { getRoot } from './getInfo.js'
import { getExtensions } from '../shared/extensionImports.js'
import { toPosixPath } from '../../utils/path.js'
import type { Compiler } from './types.js'
import { fileURLToPath } from 'node:url'
const __dirname_ = path.dirname(fileURLToPath(import.meta.url))
const loader = resolve(__dirname_, './loader.js')

const SCRIPT_FILE_RE = /\.[cm]?[jt]sx?$/
const TELEFUNC_FILE_RE = /\.telefunc\./
const TELEFUNC_SCRIPT_RE = new RegExp(`\\.telefunc${SCRIPT_FILE_RE.source}`)
const NODE_MODULES_RE = /node_modules/

function install<T extends any[]>(
  config: { context?: string; module?: { rules?: T }; plugins?: any },
  logSuccessPrefix?: string,
) {
  config.module!.rules!.push({
    test: TELEFUNC_FILE_RE,
    use: [{ loader }],
  })
  // Webpack's default context is the current working directory
  const extensions = getExtensions(toPosixPath(config.context ?? process.cwd()))
  if (extensions.client.length > 0 || extensions.server.length > 0) {
    // Adds the extension imports to the app's modules, once compiled to JavaScript
    config.module!.rules!.push({
      test: SCRIPT_FILE_RE,
      exclude: [NODE_MODULES_RE, TELEFUNC_FILE_RE],
      enforce: 'post',
      use: [{ loader }],
    })
  }
  if (logSuccessPrefix) {
    // Possible altenertive: use `process.on('exit', () => { /*...*/ })`
    //  - `afterEmitPlugin()` logs at the right time and fits well Next.js's build logs, but it may not fit the build logs of other stacks.
    //  - Reliable exit callback: https://stackoverflow.com/questions/14031763/doing-a-cleanup-action-just-before-node-js-exits/49392671#49392671
    config.plugins.push(afterEmitPlugin(logSuccessPrefix))
  }
}

function afterEmitPlugin(logSuccessPrefix: string) {
  return {
    apply: (compiler: Compiler) => {
      compiler.hooks.afterEmit.tap('AfterEmitPlugin', (_compilation: any) => {
        const root = getRoot(compiler)
        logResult(root, logSuccessPrefix, null)
      })
    },
  }
}
