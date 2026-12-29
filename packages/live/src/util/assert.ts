export { assert, assertUsage, usageError }

/** An internal invariant: failing it is a bug of `@telefunc/live`. */
function assert(condition: unknown): asserts condition {
  if (!condition) throw new Error('[@telefunc/live][Bug] You stumbled upon a bug in the source code of @telefunc/live.')
}

function assertUsage(condition: unknown, message: string): asserts condition {
  if (!condition) throw usageError(message)
}

function usageError(message: string): Error {
  return new Error(`[@telefunc/live][Wrong Usage] ${message} See https://telefunc.com/live`)
}
