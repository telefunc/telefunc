// Workaround: workerd refuses a call through an `RpcTarget` of a Durable Object that restarted since, before the call
// enters the object, but the error has no `durableObjectReset`. Only its message tells that the call never ran.
// TODO: remove once https://github.com/cloudflare/workerd/issues/9144 is released.
export { contextEnded }

function contextEnded(error: unknown): boolean {
  const message = 'The execution context which hosts this callback is no longer running.'
  return error instanceof Error && error.message === message && !('remote' in error && error.remote)
}
