export { morph }

import { flushSync } from 'react-dom'

/** Changes the page, and lets the elements with a `view-transition-name` move from their old place to the new one */
function morph(change: () => void) {
  const isStill = matchMedia('(prefers-reduced-motion: reduce)').matches
  if (isStill || !document.startViewTransition) return change()
  document.startViewTransition(() => flushSync(change))
}
