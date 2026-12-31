export { assertUsage, usageError }

import { BackendError } from 'telefunc/__internal'

function usageError(reason: string): BackendError {
  const message = `[@telefunc/postgres][Wrong Usage] ${reason}`
  return new BackendError({ code: 'denied', outcome: 'not-run', message })
}

function assertUsage(condition: unknown, reason: string): asserts condition {
  if (!condition) throw usageError(reason)
}
