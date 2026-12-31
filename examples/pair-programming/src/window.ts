export { useIsNarrow }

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
