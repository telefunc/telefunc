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
import iconIntegrations from './icons/nav/integrations.svg'
import iconLearn from './icons/nav/learn.svg'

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

const headingsDetached = [...migrations(), ...misc(), landingPage()] satisfies HeadingDetachedDefinition[]

const headings = [
  // #region Learn
  {
    level: 1,
    title: 'Learn',
    titleIcon: iconLearn,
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
  },
  {
    level: 2,
    title: 'Database',
    url: '/database',
  },
  {
    level: 2,
    title: 'Who’s signed in?',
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
    title: 'Server rendering',
    url: '/ssr',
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
  {
    level: 4,
    title: 'Without a plugin',
  },
  {
    level: 2,
    title: 'Functions in one object',
    url: '/start/object',
    sectionTitles: ['On a server of your own', 'Add-on packages'],
  },
  {
    level: 2,
    title: 'Coming from tRPC',
    url: '/trpc',
  },
  // #endregion

  // #region Guides
  {
    level: 1,
    title: 'Guides',
    titleIcon: iconGuides,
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
    sectionTitles: ["Show who's here", "Show everyone's cursor", 'Decide what people can do', 'Keep the chat history'],
  },
  {
    level: 2,
    title: 'Shared documents',
    url: '/yjs',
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
    title: 'Channels',
    url: '/channel',
    sectionTitles: ['`new Channel()`', '`Broadcast`', '`new BroadcastChannel()`'],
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

  // #region Integrations
  {
    level: 1,
    title: 'Integrations',
    titleIcon: iconIntegrations,
    color: '#ff9d2e',
  },
  {
    level: 4,
    title: 'Setup guides',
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
    title: 'Libraries',
  },
  {
    level: 2,
    title: 'RxJS',
    url: '/rxjs',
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
    sectionTitles: ['Built-in types', 'All types'],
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
    title: '`Room`',
    url: '/room-methods',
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

/** The second version of the landing page, beside `/` */
function landingPage() {
  return {
    title: 'Realtime Functions',
    url: '/v2',
    category: 'Miscellaneous',
  } as const satisfies HeadingDetachedDefinition
}
