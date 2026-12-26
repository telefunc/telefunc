export { Stack }

import React from 'react'
import iconBun from './stack/bun.svg'
import iconCloudflare from './stack/cloudflareworkers.svg'
import iconDeno from './stack/deno.svg'
import iconNest from './stack/nestjs.svg'
import iconNext from './stack/nextdotjs.svg'
import iconNode from './stack/nodedotjs.svg'
import iconNuxt from './stack/nuxt.svg'
import iconReact from './stack/react.svg'
import iconReactRouter from './stack/reactrouter.svg'
import iconSvelte from './stack/svelte.svg'
import iconVike from './stack/vike.svg'
import iconVite from './stack/vite.svg'

const tools = [
  { name: 'Next.js', href: '/next', icon: iconNext },
  { name: 'Vike', href: '/vike', icon: iconVike },
  { name: 'SvelteKit', href: '/svelte-kit', icon: iconSvelte },
  { name: 'Nuxt', href: '/nuxt', icon: iconNuxt },
  { name: 'React Router', href: '/react-router', icon: iconReactRouter },
  { name: 'React Native', href: '/react-native', icon: iconReact },
  { name: 'NestJS', href: '/nestjs', icon: iconNest },
  { name: 'Node.js', href: '/Telefunc', icon: iconNode },
  { name: 'Bun', href: '/Telefunc', icon: iconBun },
  { name: 'Deno', href: '/Telefunc', icon: iconDeno },
  { name: 'Cloudflare', href: '/stream/cloudflare', icon: iconCloudflare },
  { name: 'Vite', href: '/vite-plugin', icon: iconVite },
]

function Stack() {
  return (
    <ul className="stack">
      {tools.map(({ name, href, icon }) => (
        <li key={name}>
          <a href={href}>
            <span className="stack-icon" style={{ maskImage: `url("${icon}")` }} />
            {name}
          </a>
        </li>
      ))}
    </ul>
  )
}
