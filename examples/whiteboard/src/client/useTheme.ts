export { useTheme }

import { useSyncExternalStore } from 'react'

const systemDark = matchMedia('(prefers-color-scheme: dark)')

/** The theme of `?theme=`, which a page that embeds the board can set, else the system's. */
function useTheme(): 'light' | 'dark' {
  const isSystemDark = useSyncExternalStore(
    (onChange) => {
      systemDark.addEventListener('change', onChange)
      return () => systemDark.removeEventListener('change', onChange)
    },
    () => systemDark.matches,
  )
  const chosen = useSyncExternalStore(subscribe, () => document.documentElement.dataset.theme)
  if (chosen === 'light' || chosen === 'dark') return chosen
  if (isSystemDark) return 'dark'
  return 'light'
}

function subscribe(update: () => void) {
  const observer = new MutationObserver(update)
  observer.observe(document.documentElement, { attributeFilter: ['data-theme'] })
  return () => observer.disconnect()
}
