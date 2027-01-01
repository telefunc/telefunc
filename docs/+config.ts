export { config }

import docpress from '@gemstack/docpress/config'
import type { Config } from 'vike/types'
import { selectStack } from './+client' with { type: 'vike:pointer' }

const config = {
  extends: docpress,
  // DocPress restores saved choices before hydration. Apply the link after the tabs mount.
  onHydrationEnd: selectStack,
  onPageTransitionEnd: selectStack,
  // /start holds the setup of every framework: 650 kB, or 64 kB compressed
  vite: { build: { chunkSizeWarningLimit: 700 } },
} satisfies Config
