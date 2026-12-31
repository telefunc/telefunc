export { config }

import docpress from '@gemstack/docpress/config'
import type { Config } from 'vike/types'

const config = {
  extends: docpress,
  // /start holds the setup of every framework: 650 kB, or 64 kB compressed
  vite: { build: { chunkSizeWarningLimit: 700 } },
} satisfies Config
