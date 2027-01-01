export { onRenderClient }

import { onRenderClient as render } from '@gemstack/docpress/renderer/onRenderClient'
import type { PageContextClient } from 'vike/types'
import { asLandingPage } from './asLandingPage'

async function onRenderClient(pageContext: PageContextClient) {
  asLandingPage(pageContext)
  await render(pageContext)
}
