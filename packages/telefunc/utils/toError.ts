export { toError }

/** `err` as an `Error`: a thrown value that is none becomes the message of one. */
function toError(err: unknown): Error {
  if (err instanceof Error) return err
  try {
    return new Error(String(err))
  } catch {
    return new Error('The thrown value could not be converted to a string.')
  }
}
