export { Stack }

import React from 'react'
import iconAngular from './stack/angular.svg'
import iconBun from './stack/bun.svg'
import iconCloudflare from './stack/cloudflareworkers.svg'
import iconDeno from './stack/deno.svg'
import iconDrizzle from './stack/drizzle.svg'
import iconHono from './stack/hono.svg'
import iconKysely from './stack/kysely.svg'
import iconNest from './stack/nestjs.svg'
import iconNext from './stack/nextdotjs.svg'
import iconNode from './stack/nodedotjs.svg'
import iconOther from './stack/other.svg'
import iconPostgres from './stack/postgresql.svg'
import iconPrisma from './stack/prisma.svg'
import iconReact from './stack/react.svg'
import iconReactRouter from './stack/reactrouter.svg'
import iconRedis from './stack/redis.svg'
import iconSolid from './stack/solid.svg'
import iconSqlite from './stack/sqlite.svg'
import iconSvelte from './stack/svelte.svg'
import iconVike from './stack/vike.svg'
import iconVite from './stack/vite.svg'
import iconVue from './stack/vuedotjs.svg'

const stack = [
  {
    title: 'Your framework',
    tools: [
      { name: 'React', href: '/start', icon: iconReact },
      { name: 'Vue', href: '/start', icon: iconVue },
      { name: 'Svelte', href: '/start', icon: iconSvelte },
      { name: 'Solid', href: '/start', icon: iconSolid },
      { name: 'Angular', href: '/angular', icon: iconAngular },
      { name: 'React Native', href: '/react-native', icon: iconReact },
      { name: 'Next.js', href: '/next', icon: iconNext },
      { name: 'React Router', href: '/install', icon: iconReactRouter },
      { name: 'SvelteKit', href: '/install', icon: iconSvelte },
      { name: 'Vike', href: '/install', icon: iconVike },
      { name: 'Vite', href: '/start', icon: iconVite },
      { name: 'Any other', href: '/install#without-transformer', icon: iconOther },
    ],
  },
  {
    title: 'Your server',
    tools: [
      { name: 'Hono', href: '/install#without-transformer', icon: iconHono },
      { name: 'NestJS', href: '/nestjs', icon: iconNest },
      { name: 'Node.js', href: '/install#without-transformer', icon: iconNode },
      { name: 'Bun', href: '/install#without-transformer', icon: iconBun },
      { name: 'Deno', href: '/install#without-transformer', icon: iconDeno },
      { name: 'Cloudflare', href: '/stream/cloudflare', icon: iconCloudflare },
    ],
  },
  {
    title: 'Your database',
    tools: [
      { name: 'Drizzle', href: '/live', icon: iconDrizzle },
      { name: 'Prisma', href: '/live', icon: iconPrisma },
      { name: 'Kysely', href: '/live', icon: iconKysely },
      { name: 'PostgreSQL', href: '/live#1-install-it', icon: iconPostgres },
      { name: 'SQLite', href: '/live#1-install-it', icon: iconSqlite },
      { name: 'Redis', href: '/redis', icon: iconRedis },
    ],
  },
]

function Stack() {
  return (
    <div className="stack">
      {stack.map(({ title, tools }) => (
        <React.Fragment key={title}>
          <h3>{title}</h3>
          <ul>
            {tools.map(({ name, href, icon }) => (
              <li key={name}>
                <a href={href}>
                  <span className="stack-icon" style={{ maskImage: `url("${icon}")` }} />
                  {name}
                </a>
              </li>
            ))}
          </ul>
        </React.Fragment>
      ))}
    </div>
  )
}
