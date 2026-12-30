export { config as default }

import type { Config } from '@brillout/docpress'
import logo from './icons/telefunc.svg'
import iconNode from './icons/runtime/node.svg'
import iconExpress from './icons/runtime/express.svg'
import iconBun from './icons/runtime/bun.svg'
import iconDeno from './icons/runtime/deno.svg'
import iconCloudflare from './icons/runtime/cloudflare.svg'
import { categories, headings, headingsDetached } from './headings'
import { PROJECT_VERSION } from './utils/PROJECT_VERSION.js'
import './theme.css'

const headHtml = `<link rel="preload" href="/fonts/instrument-sans.woff2" as="font" type="font/woff2" crossorigin>
<style>
@font-face {
  font-family: 'Instrument Sans';
  font-weight: 400 700;
  font-display: swap;
  src: url('/fonts/instrument-sans.woff2') format('woff2');
}
@font-face {
  font-family: 'JetBrains Mono';
  font-weight: 400 700;
  font-display: swap;
  src: url('/fonts/jetbrains-mono.woff2') format('woff2');
}
html:root {
  --dp-font-sans: 'Instrument Sans', 'Inter Fallback', sans-serif;
  --dp-font-mono: 'JetBrains Mono', ui-monospace, SFMono-Regular, Menlo, Consolas, monospace;
}
/* Phones: code stays readable, and long lines scroll */
@media (width <= 820px) {
  html .doc-page pre { --code-font-scale: 0.9; }
}
/* Tablets: the logo on the left, the menu on the right */
@media (450px < width <= 1016px) {
  html .nav-head-content > :is(.nav-head-logo, .nav-head-start) { flex-grow: 1; }
  html .nav-head-content > .nav-head-menu-toggle { padding-right: 20px; }
}
</style>`

const config: Config = {
  headHtml,
  name: 'Telefunc',
  darkMode: true,
  tocProgress: true,
  version: PROJECT_VERSION,
  url: 'https://telefunc.com',
  tagline: 'Build realtime apps with simple functions.',
  logo,

  github: 'https://github.com/telefunc/telefunc',
  discord: 'https://discord.gg/VJKjMNMguV',
  twitter: '@brillout',

  headings,
  headingsDetached,
  categories,

  algolia: {
    appId: 'NONXS2JSTL',
    apiKey: '9bf6a6f9bc168ca425e8e19a62cd8ba1',
    indexName: 'telefunc',
  },

  umamiId: 'd03d0873-19dc-42c4-a250-cf8500171a9e',

  choices: {
    frameworks: {
      choices: [
        'Nuxt',
        'Solid',
        'Vike',
        'TanStack Start',
        'SvelteKit',
        'Astro',
        'React Router',
        'Next.js',
        'Angular',
        'Vite',
      ],
      default: 'Nuxt',
    },
    runtime: {
      choices: [
        { name: 'Node', icon: iconNode },
        { name: 'Express', icon: iconExpress, iconMono: true },
        { name: 'Bun', icon: iconBun },
        { name: 'Deno', icon: iconDeno, iconMono: true },
        { name: 'Cloudflare', icon: iconCloudflare },
      ],
      default: 'Node',
    },
    uiFrameworks: {
      choices: ['React', 'Vue', 'Solid', 'Svelte'],
      default: 'React',
    },
    orms: {
      choices: ['Prisma', 'Drizzle', 'Kysely'],
      default: 'Prisma',
    },
    databases: {
      choices: ['Postgres', 'SQLite', 'Cloudflare D1'],
      default: 'Postgres',
    },
    schemas: {
      choices: ['Zod', 'Valibot', 'ArkType'],
      default: 'Zod',
    },
  },

  navMaxWidth: 950 + 20 * 2,
  navLogoSize: 36,
  navLogoStyle: {
    position: 'relative',
    top: -1,
  },
} satisfies Config
