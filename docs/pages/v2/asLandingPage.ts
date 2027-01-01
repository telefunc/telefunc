export { asLandingPage }

import type { PageContext } from 'vike/types'

/** DocPress gives the top bar and the full width of a landing page to `/` only */
function asLandingPage(pageContext: PageContext) {
  pageContext.resolved.isLandingPage = true
  pageContext.resolved.pageTitle = null
}
