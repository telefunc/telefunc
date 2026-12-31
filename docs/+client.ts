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

selectStack()
window.navigation?.addEventListener('currententrychange', ({ from }) => {
  if (from.url && new URL(from.url).search === location.search) return
  selectStack()
})

function selectStack() {
  if (!location.search || !config.choices) return
  const params = new URLSearchParams(location.search)
  for (const group of ['frameworks', 'runtime', 'orms', 'databases']) {
    const { choices } = config.choices[group]
    const value = params.get(group)
    if (value && choices.some((item) => item === value || (typeof item === 'object' && item.name === value))) {
      select(`docpress:choice:${group}`, value)
    }
  }
}

function select(key: string, value: string) {
  localStorage.setItem(key, value)
  window.dispatchEvent(new StorageEvent('storage', { key }))
}
