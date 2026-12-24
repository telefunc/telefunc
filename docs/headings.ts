export { categories }
export { headings }
export { headingsDetached }
export type { HeadingsURL }

import type {
  Config,
  HeadingDefinition,
  HeadingDetachedDefinition as HeadingDetachedDefinition_,
} from '@brillout/docpress'
import { iconScroll, iconEyes, iconGear, iconSeedling } from '@brillout/docpress' with { type: 'vike:pointer' }
type HeadingDetachedDefinition = Omit<HeadingDetachedDefinition_, 'category'> & {
  category: CategoryNames | 'Miscellaneous'
}

type ExtractHeadingUrl<C> = C extends { url: infer N extends string } ? N : C extends string ? C : never
type HeadingsURL = ExtractHeadingUrl<(typeof headings)[number]> | ExtractHeadingUrl<(typeof headingsDetached)[number]>
type ExtractCategoryName<C> = C extends { name: infer N extends string } ? N : C extends string ? C : never
type CategoryNames = ExtractCategoryName<(typeof categories)[number]>

const categories = [
  'Guides',
  'Guides (more)',
  'API',
  'Get Started',
  'Overview',
  'Miscellaneous',
] as const satisfies Config['categories']

const headingsDetached = [...migrations(), ...misc(), ...guidesMore()] satisfies HeadingDetachedDefinition[]

const headings = [
  {
    level: 1,
    title: 'Learn',
    titleIcon: iconEyes,
    color: '#bd55dd',
    titleIconStyle: {
      width: 30,
      height: 30,
      position: 'relative',
      top: -2,
    },
  },
  {
    level: 2,
    title: 'Introduction',
    titleDocument: 'Telefunc',
    url: '/',
  },
  {
    level: 2,
    title: 'RPC',
    url: '/RPC',
  },
  {
    level: 2,
    title: 'RPC vs GraphQL/REST',
    url: '/RPC-vs-GraphQL-REST',
  },
  {
    level: 1,
    title: 'Get Started',
    titleIcon: iconSeedling,
    color: '#74d717',
  },
  {
    level: 4,
    title: 'Framework integration',
  },
  {
    level: 2,
    title: 'Next.js',
    url: '/next',
  },
  {
    level: 2,
    title: 'SvelteKit',
    url: '/svelte-kit',
  },
  {
    level: 2,
    title: 'Vike',
    url: '/vike',
  },
  {
    level: 2,
    title: 'Nuxt',
    url: '/nuxt',
  },
  {
    level: 2,
    title: 'React Native',
    url: '/react-native',
  },
  {
    level: 2,
    title: 'React Router',
    url: '/react-router',
  },
  {
    level: 2,
    title: 'NestJS',
    url: '/nestjs',
  },
  {
    level: 4,
    title: 'Bundler integration',
  },
  {
    level: 2,
    title: 'Custom bundler',
    titleInNav: 'Custom bundler',
    url: '/install',
  },
  {
    level: 1,
    title: 'Guides',
    titleIcon: iconScroll,
    color: '#ffd511',
  },
  {
    level: 4,
    title: 'Basics',
  },
  {
    level: 2,
    title: 'Permissions',
    url: '/permissions',
    sectionTitles: ['`getContext()` wrapping'],
  },
  {
    level: 2,
    title: 'Error handling',
    url: '/error-handling',
  },
  {
    level: 2,
    title: 'Form validation',
    url: '/form-validation',
    sectionTitles: ['`throw Abort(someValue)`'],
  },
  {
    level: 2,
    title: 'Event-based telefunctions',
    url: '/event-based',
  },
  {
    level: 2,
    title: 'Testing',
    url: '/testing',
  },
  {
    level: 4,
    title: 'Streaming & real-time',
  },
  {
    level: 2,
    title: 'Stream',
    url: '/stream',
  },
  {
    level: 2,
    title: '`@telefunc/tanstack-query`',
    url: '/tanstack-query',
  },
  {
    level: 2,
    title: '`@telefunc/live`',
    url: '/live',
  },
  {
    level: 2,
    title: '`@telefunc/rxjs`',
    url: '/rxjs',
  },
  {
    level: 2,
    title: '`@telefunc/yjs`',
    url: '/yjs',
  },
  {
    level: 4,
    title: 'Files',
  },
  {
    level: 2,
    title: 'File upload',
    url: '/file-upload',
  },
  {
    level: 2,
    title: 'File download',
    url: '/file-download',
  },
  {
    level: 1,
    title: 'API',
    titleIcon: iconGear,
    color: '#80c1db',
    menuModalFullWidth: true,
  },
  {
    level: 4,
    title: 'Context',
  },
  {
    level: 2,
    title: '`getContext()`',
    url: '/getContext',
  },
  {
    level: 2,
    title: '`provideTelefuncContext()`',
    url: '/provideTelefuncContext',
  },
  {
    level: 2,
    title: '`withContext()`',
    url: '/withContext',
  },
  {
    level: 4,
    title: 'Protection',
  },
  {
    level: 2,
    title: '`throw Abort()`',
    url: '/Abort',
  },
  {
    level: 2,
    title: '`shield()`',
    url: '/shield',
    sectionTitles: ['TypeScript - Automatic', 'TypeScript - Manual'],
  },
  {
    level: 4,
    title: 'Hooks',
  },
  {
    level: 2,
    title: '`onBug()`',
    url: '/onBug',
  },
  {
    level: 2,
    title: '`onAbort()`',
    url: '/onAbort',
  },
  {
    level: 2,
    title: '`onClose()`',
    url: '/onClose',
    sectionTitles: ['`context.onClose()`', '`channel.onClose()`', '`context.signal`'],
  },
  {
    level: 4,
    title: 'Config',
  },
  {
    level: 2,
    title: '`telefuncUrl`',
    url: '/telefuncUrl',
  },
  {
    level: 2,
    title: '`disableNamingConvention`',
    url: '/disableNamingConvention',
  },
  {
    level: 2,
    title: '`headers`',
    url: '/headers',
  },
  {
    level: 2,
    title: '`transport`',
    url: '/transport',
  },
  {
    level: 2,
    titleInNav: '`channel`',
    title: '`channel` (config)',
    url: '/channel-config',
  },
  {
    level: 2,
    titleInNav: '`broadcast`',
    title: '`broadcast` (config)',
    url: '/broadcast-config',
  },
  {
    level: 2,
    title: '`fetch`',
    url: '/fetch',
  },
  {
    level: 2,
    title: '`telefuncFiles`',
    url: '/telefuncFiles',
  },
  {
    level: 2,
    title: '`root`',
    url: '/root',
  },
  {
    level: 2,
    titleInNav: '`shield`',
    title: '`shield` (config)',
    url: '/shield-config',
  },
  {
    level: 2,
    title: '`log`',
    url: '/log',
  },
  {
    level: 4,
    title: 'Server Middleware',
  },
  {
    level: 2,
    title: '`new Telefunc()`',
    url: '/Telefunc',
  },
  {
    level: 2,
    title: '`serve()`',
    url: '/serve',
  },
  {
    level: 4,
    title: 'Client',
  },
  {
    level: 2,
    title: '`createClient()`',
    url: '/createClient',
  },
  {
    level: 4,
    title: 'Stream',
  },
  {
    level: 2,
    title: '`Channel`',
    url: '/channel',
    sectionTitles: ['`new Channel()`', '`Broadcast`', '`new BroadcastChannel()`'],
  },
  {
    level: 2,
    title: '`Room`',
    url: '/room',
    sectionTitles: [
      'Create and join a room',
      "Show who's in the room",
      'Send a message to everyone',
      'Show cursors and selections',
      'Send a private message',
      'Control who can join and post',
      'Stream audio or video',
      'Run on multiple servers',
      'Methods',
    ],
  },
  {
    level: 2,
    title: '`Room` config',
    url: '/room-config',
  },
  {
    level: 2,
    title: '`close()`',
    url: '/close',
  },
  {
    level: 4,
    title: 'Plugins',
  },
  {
    level: 2,
    title: 'Vite Plugin',
    url: '/vite-plugin',
  },
  {
    level: 2,
    title: 'Webpack Plugin',
    url: '/webpack-plugin',
  },
  {
    level: 2,
    title: 'Babel Plugin',
    url: '/babel-plugin',
  },
] as const satisfies HeadingDefinition[]

function migrations() {
  return (
    [
      {
        title: '`provideTelefuncContext()` Migration',
        url: '/migration/provideTelefuncContext',
      },
    ] as const
  ).map((h) => ({ ...h, category: 'Miscellaneous' as const })) satisfies HeadingDetachedDefinition[]
}

function misc() {
  return (
    [
      {
        title: '`throw Abort()` vs `throw new Error()`',
        url: '/abort-vs-error',
      },
      {
        title: 'Telefunc Transformer',
        url: '/transformer',
      },
      {
        title: 'Initial Page Data',
        url: '/initial-page-data',
      },
      {
        title: 'Initial Data',
        url: '/initial-data',
      },
      {
        title: 'Multiple Clients',
        url: '/multiple-clients',
      },
      {
        title: '❌ Non-function exports',
        url: '/warning/non-function-export',
      },
      {
        title: '❌ Multiple versions',
        url: '/warning/version-mismatch',
      },
    ] as const
  ).map((h) => ({ ...h, category: 'Miscellaneous' as const })) satisfies HeadingDetachedDefinition[]
}

function guidesMore() {
  return (
    [
      {
        title: 'Stream at Scale',
        url: '/stream/scale',
      },
      {
        title: 'Stream on Cloudflare',
        url: '/stream/cloudflare',
      },
      {
        title: '`@telefunc/redis`',
        url: '/redis',
      },
    ] as const
  ).map((h) => ({ ...h, category: 'Guides (more)' as const })) satisfies HeadingDetachedDefinition[]
}
