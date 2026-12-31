// The framework someone picks also decides which component code they see, on every page

const frameworkKey = 'docpress:choice:frameworks'
const uiFrameworkKey = 'docpress:choice:uiFrameworks'

const uiFrameworks: Record<string, string[]> = {
  Vike: ['React', 'Vue', 'Solid'],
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

window.addEventListener('storage', ({ key }) => {
  if (key !== frameworkKey) return
  const available = uiFrameworks[localStorage.getItem(frameworkKey) ?? '']
  const current = localStorage.getItem(uiFrameworkKey) ?? 'React'
  if (!available || available.includes(current)) return
  localStorage.setItem(uiFrameworkKey, available[0])
  window.dispatchEvent(new StorageEvent('storage', { key: uiFrameworkKey }))
})
