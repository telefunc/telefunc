export { whileHeld }

/** Calls `act` on `target` until the app dropped it, which a callback that held it would prevent. */
function whileHeld<T extends object, Args extends unknown[], Result>(
  target: T,
  act: (target: T, ...args: Args) => Result,
) {
  const ref = new WeakRef(target)
  return (...args: Args) => {
    const held = ref.deref()
    if (held) return act(held, ...args)
  }
}
