export { install }

import path, { resolve } from 'node:path'
import { assert } from '../../utils/assert.js'
import { getExtensions } from '../shared/extensionImports.js'
import { NODE_MODULES_RE, SCRIPT_FILE_RE, TELEFUNC_FILE_RE } from '../shared/fileSelectors.js'
import { toPosixPath } from '../../utils/path.js'
import { fileURLToPath } from 'node:url'
const __dirname_ = path.dirname(fileURLToPath(import.meta.url))
const loader = resolve(__dirname_, './loader.js')

function install<T extends any[]>(config: { context?: string; module?: { rules?: T } }) {
  const rules = config.module?.rules
  assert(rules)
  rules.push({
    test: TELEFUNC_FILE_RE,
    use: [{ loader }],
  })
  // Webpack's default context is the current working directory
  const extensions = getExtensions(toPosixPath(config.context ?? process.cwd()))
  if (extensions.client.length > 0 || extensions.server.length > 0) {
    // Adds the extension imports to the app's modules, once compiled to JavaScript
    rules.push({
      test: SCRIPT_FILE_RE,
      exclude: [NODE_MODULES_RE, TELEFUNC_FILE_RE],
      enforce: 'post',
      use: [{ loader }],
    })
  }
}
