export { categories }
export { headings }
export { headingsDetached }
export type { HeadingsURL }

import type {
  Config,
  HeadingDefinition,
  HeadingDetachedDefinition as HeadingDetachedDefinition_,
} from '@brillout/docpress'
import { iconEyes, iconGear, iconPlug, iconScroll, iconSeedling } from '@brillout/docpress' with {
  type: 'vike:pointer',
}
type HeadingDetachedDefinition = Omit<HeadingDetachedDefinition_, 'category'> & {
  category: CategoryNames | 'Miscellaneous'
}

type ExtractHeadingUrl<C> = C extends { url: infer N extends string } ? N : C extends string ? C : never
type HeadingsURL = ExtractHeadingUrl<(typeof headings)[number]> | ExtractHeadingUrl<(typeof headingsDetached)[number]>
type ExtractCategoryName<C> = C extends { name: infer N extends string } ? N : C extends string ? C : never
type CategoryNames = ExtractCategoryName<(typeof categories)[number]>

const categories = [
  'Learn',
  'Guides',
  'Demos',
  'Integrations',
  'API',
  'Miscellaneous',
] as const satisfies Config['categories']

const headingsDetached = [...migrations(), ...misc()] satisfies HeadingDetachedDefinition[]

const headings = [
  // #region Learn
  {
    level: 1,
    title: 'Learn',
    titleIcon: iconSeedling,
    color: '#74d717',
  },
  {
    level: 2,
    title: 'Introduction',
    titleDocument: 'Telefunc',
    url: '/',
  },
  {
    level: 2,
    title: 'How it works',
    url: '/how-it-works',
  },
  {
    level: 2,
    title: 'Why Telefunc?',
    url: '/why-telefunc',
  },
  {
    level: 4,
    title: 'Build an app',
  },
  {
    level: 2,
    title: 'Get started',
    url: '/start',
    sectionTitles: ['Without a build plugin'],
  },
  {
    level: 2,
    title: 'Connect your server',
    url: '/server-integration',
  },
  {
    level: 2,
    title: 'Permissions',
    url: '/permissions',
    sectionTitles: ['Write the check once'],
  },
  {
    level: 2,
    title: 'Validation',
    url: '/validation',
  },
  {
    level: 2,
    title: 'Error handling',
    url: '/error-handling',
  },
  {
    level: 2,
    title: 'Make it live',
    url: '/realtime',
  },
  {
    level: 4,
    title: 'Everyday work',
  },
  {
    level: 2,
    title: 'Best practices',
    url: '/best-practices',
  },
  {
    level: 2,
    title: 'Initial data',
    url: '/initial-data',
  },
  {
    level: 2,
    title: 'Testing',
    url: '/testing',
  },
  {
    level: 2,
    title: 'RPC, REST or GraphQL?',
    url: '/schemaless',
  },
  // #endregion

  // #region Guides
  {
    level: 1,
    title: 'Guides',
    titleIcon: iconScroll,
    color: '#ffd511',
  },
  {
    level: 4,
    title: 'Keep it in sync',
  },
  {
    level: 2,
    title: 'Live queries',
    url: '/live',
  },
  {
    level: 2,
    title: 'Rooms',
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
    title: 'Shared documents',
    url: '/yjs',
  },
  {
    level: 2,
    title: 'TanStack Query',
    url: '/tanstack-query',
  },
  {
    level: 2,
    title: 'RxJS',
    url: '/rxjs',
  },
  {
    level: 4,
    title: 'Stream it',
  },
  {
    level: 2,
    title: 'Stream',
    url: '/stream',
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
    level: 4,
    title: 'Put it online',
  },
  {
    level: 2,
    title: 'Several servers',
    url: '/stream/scale',
  },
  {
    level: 2,
    title: 'Redis',
    url: '/redis',
  },
  {
    level: 2,
    title: 'Cloudflare Workers',
    url: '/stream/cloudflare',
  },
  // #endregion

  // #region Demos
  {
    level: 1,
    title: 'Demos',
    titleIcon: iconEyes,
    color: '#bd55dd',
  },
  {
    level: 2,
    title: 'Kanban board',
    url: '/demos/kanban',
    pageDesign: { hideMenuLeft: true, contentMaxWidth: 800 },
  },
  // #endregion

  // #region Integrations
  {
    level: 1,
    title: 'Integrations',
    titleIcon: iconPlug,
    color: '#ff9d2e',
  },
  {
    level: 4,
    title: 'Frameworks',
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
    title: 'React Router',
    url: '/react-router',
  },
  {
    level: 2,
    title: 'NestJS',
    url: '/nestjs',
  },
  {
    level: 2,
    title: 'React Native',
    url: '/react-native',
  },
  {
    level: 4,
    title: 'Bundlers',
  },
  {
    level: 2,
    title: 'Vite',
    url: '/vite-plugin',
  },
  {
    level: 2,
    title: 'Webpack',
    url: '/webpack-plugin',
  },
  {
    level: 2,
    title: 'Babel',
    url: '/babel-plugin',
  },
  {
    level: 2,
    title: 'Any other bundler',
    url: '/install',
    sectionTitles: ['Without transformer', 'Add-on packages'],
  },
  // #endregion

  // #region API
  {
    level: 1,
    title: 'API',
    titleIcon: iconGear,
    color: '#80c1db',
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
  // #endregion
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
