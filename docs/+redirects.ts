export { redirects }

import type { HeadingsURL } from './headings'

// A redirect's target must be an existing page
type Target = HeadingsURL | `${HeadingsURL}#${string}`

const redirects = {
  '/remix': '/react-router',
  '/httpHeaders': '/config#headers',
  '/telefunc': '/serve',
  '/server': '/Telefunc',
  '/initial-page-data': '/initial-data',
  '/transformer': '/how-it-works',
  '/RPC': '/schemaless#rpc',
  '/RPC-vs-GraphQL-REST': '/schemaless',
  '/event-based': '/best-practices',
  '/abort-vs-error': '/error-handling#error-flows',
  '/form-validation': '/validation',
  '/multiple-clients': '/createClient#several-servers',
  '/tanstack-query': '/live',
  '/room-config': '/room-methods#timeouts',
  '/telefuncUrl': '/config#telefuncurl',
  '/headers': '/config#headers',
  '/fetch': '/config#fetch',
  '/shield-config': '/config#shield',
  '/log': '/config#log',
  '/disableNamingConvention': '/config#disablenamingconvention',
  '/root': '/config#root-and-telefuncfiles',
  '/telefuncFiles': '/config#root-and-telefuncfiles',
  '/vite-plugin': '/install#vite-plugin',
  '/webpack-plugin': '/install#webpack-plugin',
  '/babel-plugin': '/install#without-transformer',
  '/nuxt': '/install',
} satisfies Record<string, Target>
