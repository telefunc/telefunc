export { toError }

/** `err` as an `Error`: a thrown value that is none becomes the message of one. */
function toError(err: unknown): Error {
  return err instanceof Error ? err : new Error(String(err))
}
