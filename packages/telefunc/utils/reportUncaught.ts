export { reportUncaught }

/** Reports `err` as uncaught, on its own, and goes on. */
function reportUncaught(err: unknown): void {
  queueMicrotask(() => {
    throw err
  })
}
