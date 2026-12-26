export { useIsNarrow, switchTheme }

import { useSyncExternalStore } from 'react'

const NARROW = matchMedia('(max-width: 720px)')

/** Whether there is no room for the code and the tests side by side. */
function useIsNarrow(): boolean {
  return useSyncExternalStore(subscribe, () => NARROW.matches)
}

function subscribe(onChange: () => void): () => void {
  NARROW.addEventListener('change', onChange)
  return () => NARROW.removeEventListener('change', onChange)
}

/** `theme.js` applies the choice on the next visit. */
function switchTheme(): void {
  const { dataset } = document.documentElement
  const isDark = getComputedStyle(document.documentElement).colorScheme === 'dark'
  const prefersDark = matchMedia('(prefers-color-scheme: dark)').matches && !dataset.theme
  let theme = 'dark'
  if (isDark || prefersDark) theme = 'light'
  dataset.theme = theme
  try {
    localStorage.setItem('theme', theme)
  } catch {}
}
