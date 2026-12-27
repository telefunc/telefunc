export { isBatchError, throwUnbatched, withAppIndex }

/** A `LibsqlBatchError` tells the index of the statement that failed: the app's, not among the queries of ours. */
function withAppIndex(err: unknown, appIndexOf: (sent: number) => number | undefined): unknown {
  if (isBatchError(err)) err.statementIndex = appIndexOf(err.statementIndex)
  return err
}

type BatchError = Error & Record<'statementIndex' | 'code' | 'extendedCode' | 'rawCode', any>
function isBatchError(err: unknown): err is BatchError {
  return err instanceof Error && 'statementIndex' in err && typeof err.statementIndex === 'number'
}

/** Throws the error of a statement of the app's that a batch of ours sent, as `execute()` throws it: a `LibsqlError`,
 *  whose message a `LibsqlBatchError` starts with the code once more. */
function throwUnbatched(err: unknown): never {
  if (!isBatchError(err)) throw err
  const { message, code, extendedCode, rawCode, cause } = err
  const LibsqlError = Object.getPrototypeOf(err.constructor) as new (...fields: unknown[]) => Error
  throw new LibsqlError(message.replaceAll(`${code}: `, ''), code, extendedCode, rawCode, cause)
}
