export { categories }
export { headings }
export { headingsDetached }
export type { HeadingsURL }

import type {
  Config,
  HeadingDefinition,
  HeadingDetachedDefinition as HeadingDetachedDefinition_,
} from '@gemstack/docpress'
import iconApi from './icons/nav/api.svg'
import iconDemos from './icons/nav/demos.svg'
import iconGuides from './icons/nav/guides.svg'

type HeadingDetachedDefinition = Omit<HeadingDetachedDefinition_, 'category'> & {
  category: CategoryNames | 'Miscellaneous'
}

type ExtractHeadingUrl<C> = C extends { url: infer N extends string } ? N : C extends string ? C : never
type HeadingsURL = ExtractHeadingUrl<(typeof headings)[number]> | ExtractHeadingUrl<(typeof headingsDetached)[number]>
type ExtractCategoryName<C> = C extends { name: infer N extends string } ? N : C extends string ? C : never
type CategoryNames = ExtractCategoryName<(typeof categories)[number]>

const categories = ['Docs', 'API', 'Demos', 'Miscellaneous'] as const satisfies Config['categories']

const headingsDetached = [...migrations(), ...misc()] satisfies HeadingDetachedDefinition[]

const headings = [
  // #region Docs
  {
    level: 1,
    title: 'Docs',
    titleIcon: iconGuides,
    color: '#ffd511',
  },
  {
    level: 4,
    title: 'Get started',
  },
  {
    level: 2,
    title: 'Introduction',
    titleDocument: 'Telefunc',
    url: '/',
  },
  {
    level: 2,
    title: 'Why Telefunc?',
    url: '/why-telefunc',
  },
  {
    level: 2,
    title: 'Installation',
    url: '/start',
  },
  {
    level: 4,
    title: 'Your app',
  },
  {
    level: 2,
    title: 'Load and save data',
    url: '/database',
  },
  {
    level: 2,
    title: 'Signed-in user',
    url: '/authentication',
  },
  {
    level: 2,
    title: 'Permissions',
    url: '/permissions',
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
    title: 'Server rendering',
    url: '/ssr',
  },
  {
    level: 2,
    title: 'TanStack Query',
    url: '/tanstack-query',
  },
  {
    level: 2,
    title: 'TanStack DB',
    url: '/tanstack-db',
  },
  {
    level: 2,
    title: 'Best practices',
    url: '/best-practices',
  },
  {
    level: 2,
    title: 'Testing',
    url: '/testing',
  },
  {
    level: 4,
    title: 'Realtime',
  },
  {
    level: 2,
    titleInNav: 'Which one to use',
    title: 'Realtime',
    url: '/realtime',
  },
  {
    level: 2,
    title: 'Live queries',
    url: '/live',
    sectionTitles: ['What can be live', 'Each user’s own rows', 'Combine queries', 'How it works'],
  },
  {
    level: 2,
    title: 'Rooms',
    url: '/room',
    sectionTitles: ["Show who's here", 'Keep the chat history', 'Decide what people can do', 'Send a private message'],
  },
  {
    level: 2,
    title: 'Shared documents',
    url: '/yjs',
  },
  {
    level: 2,
    title: 'Streaming',
    url: '/stream',
  },
  {
    level: 2,
    title: 'Broadcasts',
    url: '/broadcast',
  },
  {
    level: 2,
    title: 'Channels',
    url: '/channel',
  },
  {
    level: 2,
    title: 'Games and bots',
    url: '/room-host',
  },
  {
    level: 2,
    title: 'Delivery guarantees',
    url: '/delivery',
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
    title: 'Postgres',
    url: '/postgres',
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
  {
    level: 4,
    title: 'Works with',
  },
  {
    level: 2,
    title: 'Without the plugin',
    url: '/start/object',
    sectionTitles: ['On a server of your own', 'Add-on packages'],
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
    level: 2,
    title: 'RxJS',
    url: '/rxjs',
  },
  {
    level: 4,
    title: 'Switch to Telefunc',
  },
  {
    level: 2,
    title: 'Coming from tRPC',
    url: '/trpc',
  },
  {
    level: 2,
    title: 'Migrate from 0.4',
    url: '/migration',
  },
  {
    level: 2,
    title: 'RPC, REST or GraphQL?',
    url: '/schemaless',
  },
  // #endregion

  // #region API
  {
    level: 1,
    title: 'API',
    titleIcon: iconApi,
    color: '#80c1db',
  },
  {
    level: 4,
    title: 'Server middleware',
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
    sectionTitles: ['Built-in types', 'All types'],
  },
  {
    level: 2,
    title: 'Errors',
    url: '/errors',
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
    title: 'Realtime',
  },
  {
    level: 2,
    title: '`.live()`',
    url: '/live-methods',
  },
  {
    level: 2,
    title: '`Room`',
    url: '/room-methods',
  },
  {
    level: 2,
    title: '`Doc`',
    url: '/yjs-methods',
  },
  {
    level: 2,
    title: '`Channel`',
    url: '/channel-methods',
  },
  {
    level: 2,
    title: '`Broadcast`',
    url: '/broadcast-methods',
  },
  {
    level: 2,
    title: '`close()`',
    url: '/close',
  },
  {
    level: 4,
    title: 'Files',
  },
  {
    level: 2,
    title: '`download()`',
    url: '/download',
  },
  {
    level: 4,
    title: 'Config',
  },
  {
    level: 2,
    title: 'Config',
    url: '/config',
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
  // #endregion

  // #region Demos
  {
    level: 1,
    title: 'Demos',
    titleIcon: iconDemos,
    color: '#bd55dd',
  },
  {
    level: 2,
    title: 'Whiteboard',
    url: '/demos/whiteboard',
    pageDesign: { hideMenuLeft: true, contentMaxWidth: 800 },
  },
  {
    level: 2,
    title: 'Kanban board',
    url: '/demos/kanban',
    pageDesign: { hideMenuLeft: true, contentMaxWidth: 800 },
  },
  {
    level: 2,
    title: 'Drawing game',
    url: '/demos/drawing-game',
    pageDesign: { hideMenuLeft: true, contentMaxWidth: 800 },
  },
  {
    level: 2,
    title: 'Pair programming',
    url: '/demos/pair-programming',
    pageDesign: { hideMenuLeft: true, contentMaxWidth: 800 },
  },
  // #endregion
] as const satisfies HeadingDefinition[]

function migrations() {
  return (
    [
      {
        title: '`provideTelefuncContext()` migration',
        url: '/migration/provideTelefuncContext',
      },
    ] as const
  ).map((h) => ({ ...h, category: 'Miscellaneous' as const })) satisfies HeadingDetachedDefinition[]
}

function misc() {
  return (
    [
      {
        title: 'Non-function exports',
        url: '/warning/non-function-export',
      },
      {
        title: 'Multiple versions',
        url: '/warning/version-mismatch',
      },
    ] as const
  ).map((h) => ({ ...h, category: 'Miscellaneous' as const })) satisfies HeadingDetachedDefinition[]
}
