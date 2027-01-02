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
  '/telefuncFiles': '/migration#names',
  '/webpack-plugin': '/migration#names',
  '/babel-plugin': '/migration#names',
  '/server': '/Telefunc',
  '/initial-page-data': '/ssr',
  '/transformer': '/why-telefunc#what-the-browser-downloads',
  '/how-it-works': '/why-telefunc#how-it-works',
  '/RPC': '/schemaless#rpc',
  '/RPC-vs-GraphQL-REST': '/schemaless#which-one-to-choose',
  '/event-based': '/best-practices#naming-convention',
  '/abort-vs-error': '/Abort',
  '/form-validation': '/validation#a-form-with-several-fields',
  '/multiple-clients': '/createClient#several-servers',
  '/tanstack-query': '/live#tanstack-query',
  '/room-config': '/room-methods#room-options',
  '/telefuncUrl': '/config#telefuncurl',
  '/headers': '/config#headers',
  '/fetch': '/config#fetch',
  '/maxPayloadSize': '/config#maxpayloadsize',
  '/shield-config': '/config#shield',
  '/log': '/config#log',
  '/disableNamingConvention': '/config#disablenamingconvention',
  '/root': '/config#monorepo',
  '/vite-plugin': '/start?frameworks=Vite#set-it-up',
  '/nuxt': '/start?frameworks=Nuxt',
  '/svelte-kit': '/start?frameworks=SvelteKit',
  '/react-router': '/start?frameworks=React%20Router',
  '/vike': '/start?frameworks=Vike',
  '/install': '/start',
  '/initial-data': '/ssr',
} satisfies Record<string, Target>
