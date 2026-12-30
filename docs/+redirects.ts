export { redirects }

import type { HeadingsURL } from './headings'

// A redirect's target must be an existing page
type Target = HeadingsURL | `${HeadingsURL}#${string}`

const redirects = {
  '/remix': '/install',
  '/httpHeaders': '/config#headers',
  '/telefunc': '/serve',
  '/server': '/Telefunc',
  '/initial-page-data': '/best-practices#let-your-framework-load-the-first-data',
  '/transformer': '/how-it-works',
  '/RPC': '/schemaless#rpc',
  '/RPC-vs-GraphQL-REST': '/schemaless',
  '/event-based': '/best-practices',
  '/abort-vs-error': '/error-handling#error-flows',
  '/form-validation': '/validation',
  '/multiple-clients': '/createClient',
  '/tanstack-query': '/live#tanstack-query',
  '/room-config': '/room-methods#timeouts',
  '/telefuncUrl': '/config#telefuncurl',
  '/headers': '/config#headers',
  '/fetch': '/config#fetch',
  '/maxPayloadSize': '/config#maxpayloadsize',
  '/shield-config': '/config#shield',
  '/log': '/config#log',
  '/disableNamingConvention': '/config#disablenamingconvention',
  '/root': '/best-practices#keep-it-next-to-its-component',
  '/telefuncFiles': '/install#without-transformer',
  '/vite-plugin': '/install#vite-plugin',
  '/webpack-plugin': '/install',
  '/babel-plugin': '/install#without-transformer',
  '/nuxt': '/install',
  '/svelte-kit': '/install',
  '/react-router': '/install',
  '/vike': '/install',
  '/initial-data': '/best-practices#let-your-framework-load-the-first-data',
} satisfies Record<string, Target>
