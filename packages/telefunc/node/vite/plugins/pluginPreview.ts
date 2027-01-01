export { pluginPreview }

import type { Plugin } from 'vite'
import { applyPreview } from '../../../utils/isDev.js'
import { addTelefuncMiddleware } from '../shared/addTelefuncMiddleware.js'

function pluginPreview(): Plugin[] {
  return [
    {
      name: 'telefunc:pluginPreview',
      apply: applyPreview,
      // Ensure that SvelteKit's configurePreviewServer() has precedence, see https://github.com/telefunc/telefunc/pull/54
      enforce: 'post',
      configurePreviewServer: {
        order: 'post',
        handler(server) {
          return () => {
            ;(process.env as Record<string, string>).NODE_ENV = 'production'
            addTelefuncMiddleware(server.middlewares)
          }
        },
      },
    },
  ]
}
