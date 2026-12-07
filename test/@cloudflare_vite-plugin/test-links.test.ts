import { runCommandThatTerminates } from '@brillout/test-e2e'
await runCommandThatTerminates('node links/run.mjs', { timeout: 5 * 60 * 1000 })
