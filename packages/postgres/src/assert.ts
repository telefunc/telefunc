export { assertUsage, usageError }

import { type BackendError, NotRunError } from 'telefunc/__internal'

function usageError(reason: string): BackendError {
  const message = `[@telefunc/postgres][Wrong Usage] ${reason}`
  return new NotRunError({ code: 'denied', message })
}

function assertUsage(condition: unknown, reason: string): asserts condition {
  if (!condition) throw usageError(reason)
}
