export { config }

import docpress from '@gemstack/docpress/config'
import type { Config } from 'vike/types'
import { selectStack } from './+client' with { type: 'vike:pointer' }

const config = {
  extends: docpress,
  // DocPress restores saved choices before hydration. Apply the link after the tabs mount.
  onHydrationEnd: selectStack,
  onPageTransitionEnd: selectStack,
  // The /start page includes the setup guides for every framework.
  vite: { build: { chunkSizeWarningLimit: 1400 } },
} satisfies Config
