export { Stack }

import React from 'react'
import iconAngular from './stack/angular.svg'
import iconAstro from './stack/astro.svg'
import iconBun from './stack/bun.svg'
import iconCloudflare from './stack/cloudflareworkers.svg'
import iconDeno from './stack/deno.svg'
import iconDrizzle from './stack/drizzle.svg'
import iconHono from './stack/hono.svg'
import iconKysely from './stack/kysely.svg'
import iconNest from './stack/nestjs.svg'
import iconNext from './stack/nextdotjs.svg'
import iconNode from './stack/nodedotjs.svg'
import iconNuxt from './stack/nuxt.svg'
import iconOther from './stack/other.svg'
import iconPostgres from './stack/postgresql.svg'
import iconPrisma from './stack/prisma.svg'
import iconReact from './stack/react.svg'
import iconReactRouter from './stack/reactrouter.svg'
import iconRedis from './stack/redis.svg'
import iconSolid from './stack/solid.svg'
import iconSqlite from './stack/sqlite.svg'
import iconSvelte from './stack/svelte.svg'
import iconTanStack from './stack/tanstack.svg'
import iconVike from './stack/vike.svg'
import iconVite from './stack/vite.svg'

const stack = [
  {
    title: 'Framework',
    tools: [
      { name: 'Vike', href: '/start?frameworks=Vike', icon: iconVike },
      { name: 'Nuxt', href: '/start?frameworks=Nuxt', icon: iconNuxt },
      { name: 'Solid', href: '/start?frameworks=Solid', icon: iconSolid },
      { name: 'TanStack Start', href: '/start?frameworks=TanStack%20Start', icon: iconTanStack },
      { name: 'SvelteKit', href: '/start?frameworks=SvelteKit', icon: iconSvelte },
      { name: 'Astro', href: '/start?frameworks=Astro', icon: iconAstro },
      { name: 'React Router', href: '/start?frameworks=React%20Router', icon: iconReactRouter },
      { name: 'Next.js', href: '/start?frameworks=Next.js', icon: iconNext },
      { name: 'Angular', href: '/start?frameworks=Angular', icon: iconAngular },
      { name: 'Vite', href: '/start?frameworks=Vite', icon: iconVite },
      { name: 'React Native', href: '/react-native', icon: iconReact },
      { name: 'Any other', href: '/start/object', icon: iconOther },
    ],
  },
  {
    title: 'Server',
    tools: [
      { name: 'Hono', href: '/start/object?runtime=Node#own-server', icon: iconHono },
      { name: 'NestJS', href: '/nestjs', icon: iconNest },
      { name: 'Node.js', href: '/start/object?runtime=Node#own-server', icon: iconNode },
      { name: 'Bun', href: '/start/object?runtime=Bun#own-server', icon: iconBun },
      { name: 'Deno', href: '/start/object?runtime=Deno#own-server', icon: iconDeno },
      { name: 'Cloudflare', href: '/stream/cloudflare', icon: iconCloudflare },
    ],
  },
  {
    title: 'Database',
    tools: [
      { name: 'Prisma', href: '/live?orms=Prisma#2-wrap-your-database', icon: iconPrisma },
      { name: 'Drizzle', href: '/live?orms=Drizzle#2-wrap-your-database', icon: iconDrizzle },
      { name: 'Kysely', href: '/live?orms=Kysely#2-wrap-your-database', icon: iconKysely },
      { name: 'PostgreSQL', href: '/live?databases=Postgres#2-wrap-your-database', icon: iconPostgres },
      { name: 'SQLite', href: '/live?databases=SQLite#2-wrap-your-database', icon: iconSqlite },
      { name: 'Redis', href: '/redis', icon: iconRedis },
    ],
  },
]

function Stack() {
  return (
    <dl className="stack">
      {stack.map(({ title, tools }) => (
        <div key={title}>
          <dt>{title}</dt>
          <dd>
            {tools.map(({ name, href, icon }) => (
              <a key={name} href={href}>
                <span className="stack-icon" style={{ maskImage: `url("${icon}")` }} />
                {name}
              </a>
            ))}
          </dd>
        </div>
      ))}
    </dl>
  )
}
