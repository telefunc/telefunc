export { morph }

import { flushSync } from 'react-dom'

let latest: ViewTransition | null = null

/** Changes the page, and lets the elements with a `view-transition-name` move from their old place to the new one */
function morph(change: () => void) {
  const isStill = matchMedia('(prefers-reduced-motion: reduce)').matches
  if (isStill || !document.startViewTransition) return change()
  const root = document.documentElement
  root.dataset.morphing = ''
  const transition = document.startViewTransition(() => flushSync(change))
  // A newer one still needs it
  latest = transition
  transition.finished.finally(() => {
    if (latest === transition) delete root.dataset.morphing
  })
}
