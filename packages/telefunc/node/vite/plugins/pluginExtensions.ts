export { pluginExtensions }

import { isCSSRequest, type Plugin } from 'vite'
import path from 'node:path'
import { addExtensionImports } from '../../shared/addExtensionImports.js'
import { getExtensions, type Extensions } from '../../shared/extensionImports.js'
import { toPosixPath } from '../../../utils/path.js'

function pluginExtensions(): Plugin[] {
  let extensions: Extensions
  return [
    {
      name: 'telefunc:pluginExtensions',
      // Runs after the modules are compiled to JavaScript, and before Vite rewrites their imports
      enforce: 'post',
      config(config) {
        extensions = getExtensions(toPosixPath(path.resolve(config.root ?? '')))
        return {
          resolve: {
            // A file of another workspace package gets the app's extensions, which its own package may not have
            dedupe: extensions.names,
          },
          optimizeDeps: {
            // Vite's scanner doesn't see the imports this plugin adds: without this, it re-runs its optimizer when it meets them
            include: extensions.client,
            // It reads `.telefunc.ts` files for the browser too, and the server sides don't build there
            exclude: extensions.server,
          },
        }
      },
      transform: {
        filter: { code: 'telefunc', id: { exclude: /node_modules/ } },
        handler(code, id, options) {
          // Vite serves `<link>` stylesheets as raw CSS (`?direct`) in dev, which is not JavaScript
          if (isCSSRequest(id)) return
          return addExtensionImports(code, id, extensions, Boolean(options?.ssr))
        },
      },
    },
  ]
}
