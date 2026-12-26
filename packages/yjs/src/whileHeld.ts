export { whileHeld }

/** Calls `act` on `target` until the app dropped it, which a callback that held it would prevent. */
function whileHeld<T extends object, Args extends unknown[]>(target: T, act: (target: T, ...args: Args) => void) {
  const ref = new WeakRef(target)
  return (...args: Args) => {
    const held = ref.deref()
    if (held) act(held, ...args)
  }
}
