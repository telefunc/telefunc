export { Stack }

import React from 'react'
import iconBun from '../../icons/runtime/bun.svg'
import iconCloudflare from '../../icons/runtime/cloudflare.svg'
import iconDeno from '../../icons/runtime/deno.svg'
import iconNode from '../../icons/runtime/node.svg'

const frameworks = [
  { name: 'Next.js', href: '/next' },
  { name: 'SvelteKit', href: '/svelte-kit' },
  { name: 'Vike', href: '/vike' },
  { name: 'Nuxt', href: '/nuxt' },
  { name: 'React Router', href: '/react-router' },
  { name: 'NestJS', href: '/nestjs' },
  { name: 'React Native', href: '/react-native' },
]
const runtimes = [
  { name: 'Node.js', icon: iconNode },
  { name: 'Bun', icon: iconBun },
  { name: 'Deno', icon: iconDeno, className: 'dp-icon-mono' },
  { name: 'Cloudflare Workers', icon: iconCloudflare },
]

function Stack() {
  return (
    <dl className="stack">
      <div>
        <dt>Frameworks</dt>
        <dd>
          {frameworks.map(({ name, href }) => (
            <a key={href} href={href}>
              {name}
            </a>
          ))}
        </dd>
      </div>
      <div>
        <dt>Servers</dt>
        <dd>
          {runtimes.map(({ name, icon, className }) => (
            <a key={name} href="/Telefunc">
              <img src={icon} alt="" width={20} height={20} className={className} />
              {name}
            </a>
          ))}
        </dd>
      </div>
    </dl>
  )
}
