export { redirects }

import type { HeadingsURL } from './headings'

// A redirect's target must be an existing page
type Target = HeadingsURL | `${HeadingsURL}#${string}`

const redirects = {
  '/remix': '/react-router',
  '/httpHeaders': '/headers',
  '/telefunc': '/serve',
  '/server': '/Telefunc',
  '/initial-page-data': '/initial-data',
  '/transformer': '/how-it-works',
  '/RPC': '/schemaless#rpc',
  '/RPC-vs-GraphQL-REST': '/schemaless',
  '/event-based': '/best-practices',
  '/abort-vs-error': '/error-handling#error-flows',
  '/form-validation': '/validation',
  '/multiple-clients': '/best-practices#several-apps',
} satisfies Record<string, Target>
