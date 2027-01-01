export { onRenderHtml }

import { onRenderHtml as render } from '@gemstack/docpress/renderer/onRenderHtml'
import type { PageContextServer } from 'vike/types'
import { asLandingPage } from './asLandingPage'

function onRenderHtml(pageContext: PageContextServer) {
  asLandingPage(pageContext)
  return render(pageContext)
}
