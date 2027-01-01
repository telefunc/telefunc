export { selectStack }

import config from './+docpress'
import { databaseKey, ormKey, select } from './utils/select'

const frameworkKey = 'docpress:choice:frameworks'
const uiFrameworkKey = 'docpress:choice:uiFrameworks'

const uiFrameworks: Record<string, string[]> = {
  Vike: ['React', 'Vue'],
  Nuxt: ['Vue'],
  Solid: ['Solid'],
  'TanStack Start': ['React'],
  SvelteKit: ['Svelte'],
  Astro: ['React', 'Vue', 'Solid', 'Svelte'],
  'React Router': ['React'],
  'Next.js': ['React'],
  Angular: ['Angular'],
  Analog: ['Angular'],
  Vite: ['React', 'Vue', 'Solid', 'Svelte'],
}

// Keep the latest choice and adjust the other one if they don't work together
window.addEventListener('storage', ({ key }) => {
  if (key === databaseKey || key === ormKey) {
    const orm = localStorage.getItem(ormKey) ?? 'Prisma'
    if (orm !== 'Prisma' || localStorage.getItem(databaseKey) !== 'Cloudflare D1') return
    if (key === ormKey) select(databaseKey, 'Postgres')
    else select(ormKey, 'Drizzle')
    return
  }

  if (key !== frameworkKey) return
  const available = uiFrameworks[localStorage.getItem(frameworkKey) ?? '']
  const current = localStorage.getItem(uiFrameworkKey) ?? 'React'
  if (!available || available.includes(current)) return
  select(uiFrameworkKey, available[0])
})

function selectStack() {
  if (!location.search || !config.choices) return
  const url = new URL(location.href)
  for (const group of ['frameworks', 'runtime', 'orms', 'databases']) {
    const { choices } = config.choices[group]
    const value = url.searchParams.get(group)
    if (value && choices.some((item) => item === value || (typeof item === 'object' && item.name === value))) {
      select(`docpress:choice:${group}`, value)
      url.searchParams.delete(group)
    }
  }
  if (url.href !== location.href) history.replaceState(history.state, '', url)
}
