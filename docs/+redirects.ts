export { redirects }

import type { HeadingsURL } from './headings'

// A redirect's target must be an existing page
type Target = HeadingsURL | `${HeadingsURL}#${string}` | `${HeadingsURL}?${string}`

const redirects = {
  '/remix': '/start?frameworks=React%20Router',
  '/next': '/start?frameworks=Next.js',
  '/angular': '/start?frameworks=Angular',
  '/server-integration': '/authentication',
  '/telefunc': '/migration#names',
  '/httpHeaders': '/migration#names',
  '/telefuncFiles': '/migration#without-plugin',
  '/webpack-plugin': '/migration#without-plugin',
  '/babel-plugin': '/migration#without-plugin',
  '/server': '/Telefunc',
  '/initial-page-data': '/ssr',
  '/transformer': '/why-telefunc#how-it-works',
  '/how-it-works': '/why-telefunc#how-it-works',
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
  '/root': '/config#on-your-server',
  '/vite-plugin': '/start?frameworks=Vite',
  '/nuxt': '/start?frameworks=Nuxt',
  '/svelte-kit': '/start?frameworks=SvelteKit',
  '/react-router': '/start?frameworks=React%20Router',
  '/vike': '/start?frameworks=Vike',
  '/install': '/start/object',
  '/initial-data': '/ssr',
} satisfies Record<string, Target>
