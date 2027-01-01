export { config as default }

import type { Config } from '@gemstack/docpress'
import logo from './icons/telefunc.svg'
import iconNode from './icons/runtime/node.svg'
import iconExpress from './icons/runtime/express.svg'
import iconBun from './icons/runtime/bun.svg'
import iconDeno from './icons/runtime/deno.svg'
import iconCloudflare from './icons/runtime/cloudflare.svg'
import iconAngular from './pages/index/sections/stack/angular.svg'
import iconAstro from './pages/index/sections/stack/astro.svg'
import iconNext from './pages/index/sections/stack/nextdotjs.svg'
import iconNuxt from './pages/index/sections/stack/nuxt.svg'
import iconReactRouter from './pages/index/sections/stack/reactrouter.svg'
import iconSolid from './pages/index/sections/stack/solid.svg'
import iconSvelte from './pages/index/sections/stack/svelte.svg'
import iconTanStack from './pages/index/sections/stack/tanstack.svg'
import iconVike from './pages/index/sections/stack/vike.svg'
import iconVite from './pages/index/sections/stack/vite.svg'
import iconDrizzle from './pages/index/sections/stack/drizzle.svg'
import iconKysely from './pages/index/sections/stack/kysely.svg'
import iconPostgres from './pages/index/sections/stack/postgresql.svg'
import iconPrisma from './pages/index/sections/stack/prisma.svg'
import iconSqlite from './pages/index/sections/stack/sqlite.svg'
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

const codeLangIconStyle = { marginBottom: '0.5px', height: '11.5px' }

const config: Config = {
  headHtml,
  name: 'Telefunc',
  darkMode: true,
  tocProgress: true,
  version: PROJECT_VERSION,
  url: 'https://telefunc.com',
  banner: 'https://telefunc.com/telefunc.png',
  tagline: 'Realtime Functions.',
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
    codeLang: {
      choices: [
        { name: 'TypeScript', icon: '/icons/typescript.svg', iconStyle: codeLangIconStyle },
        { name: 'JavaScript', icon: '/icons/javascript.svg', iconStyle: codeLangIconStyle },
      ],
      default: 'TypeScript',
    },
    frameworks: {
      choices: [
        { name: 'Vike', icon: iconVike, iconMono: true },
        { name: 'Nuxt', icon: iconNuxt, iconMono: true },
        { name: 'Solid', icon: iconSolid, iconMono: true },
        { name: 'TanStack Start', icon: iconTanStack, iconMono: true },
        { name: 'SvelteKit', icon: iconSvelte, iconMono: true },
        { name: 'Astro', icon: iconAstro, iconMono: true },
        { name: 'React Router', icon: iconReactRouter, iconMono: true },
        { name: 'Next.js', icon: iconNext, iconMono: true },
        { name: 'Angular', icon: iconAngular, iconMono: true },
        { name: 'Analog', icon: iconAngular, iconMono: true },
        { name: 'Vite', icon: iconVite, iconMono: true },
      ],
      default: 'Vike',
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
      choices: ['React', 'Vue', 'Solid', 'Svelte', 'Angular'],
      default: 'React',
    },
    databases: {
      choices: [
        { name: 'Postgres', icon: iconPostgres, iconMono: true },
        { name: 'SQLite', icon: iconSqlite, iconMono: true },
        { name: 'Cloudflare D1', icon: iconCloudflare },
      ],
      default: 'Postgres',
    },
    orms: {
      choices: [
        { name: 'Prisma', icon: iconPrisma, iconMono: true },
        { name: 'Drizzle', icon: iconDrizzle, iconMono: true },
        { name: 'Kysely', icon: iconKysely, iconMono: true },
      ],
      default: 'Prisma',
    },
    postgresDrivers: {
      choices: ['pg', 'Postgres.js'],
      default: 'pg',
    },
  },

  navMaxWidth: 950 + 20 * 2,
  navLogoSize: 36,
  navLogoStyle: {
    position: 'relative',
    top: -1,
  },
} satisfies Config
