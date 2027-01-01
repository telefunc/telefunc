export { selectStack }

import config from './+docpress'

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

// The framework also decides which component code the reader sees on every page
window.addEventListener('storage', ({ key }) => {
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

function select(key: string, value: string) {
  localStorage.setItem(key, value)
  window.dispatchEvent(new StorageEvent('storage', { key }))
}
