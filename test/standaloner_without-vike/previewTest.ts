export { runPreview }

import { run } from '@brillout/test-e2e'

function runPreview() {
  run('pnpm run preview', {
    tolerateError: ({ logText }) => logText.includes('[build:warning]') && logText.includes('skipped: missing name.'),
  })
}
