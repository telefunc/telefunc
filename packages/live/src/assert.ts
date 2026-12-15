export { assertUsage, usageError }

function assertUsage(condition: unknown, message: string): asserts condition {
  if (!condition) throw usageError(message)
}

function usageError(message: string): Error {
  return new Error(`[@telefunc/live][Wrong Usage] ${message}`)
}
