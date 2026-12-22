export { wrapProxy, untether, tetherTo, tetherWrapperTo, tetherResolved }

import { getGlobalObject } from './getGlobalObject.js'
import { isAsyncGenerator } from './isAsyncGenerator.js'
import { isObjectOrFunction } from './isObjectOrFunction.js'

/** Keeps the wrapper reachable as long as any object derived from it (e.g. a
 *  ReadableStreamReader obtained via `stream.getReader()`, a Promise chain, a
 *  Subscription) is still alive. Without this, method calls on the wrapper would
 *  return objects that reference `target` directly — the wrapper itself would
 *  become unreachable and GC would fire close() prematurely, closing the
 *  underlying resource while the user is still consuming it.
 *
 *  WeakMap semantics: as long as the derived object (key) is reachable, the
 *  wrapper (value) is held strongly, so FinalizationRegistry won't collect it.
 *  Null once `untether()` let the derived object go for good. */
const { keepWrapperAlive, wrappers, pendingAsOwner, pendingAsOwned } = getGlobalObject('utils/wrapProxy.ts', () => ({
  keepWrapperAlive: new WeakMap<object, unknown>(),
  /** Each wrapped value's wrapper, which only its user's references keep alive. */
  wrappers: new WeakMap<object, WeakRef<object>>(),
  pendingAsOwner: new WeakMap<object, WeakRef<object>[]>(),
  pendingAsOwned: new WeakMap<object, WeakRef<object>[]>(),
}))

function registerWrapper(target: object, wrapper: object): void {
  wrappers.set(target, new WeakRef(wrapper))
  const ownedRefs = pendingAsOwner.get(target)
  if (ownedRefs) {
    pendingAsOwner.delete(target)
    for (const ref of ownedRefs) {
      const owned = ref.deref()
      const ownedWrapper = owned && wrappers.get(owned)?.deref()
      if (ownedWrapper) tether(wrapper, ownedWrapper)
    }
  }
  const ownerRefs = pendingAsOwned.get(target)
  if (ownerRefs) {
    pendingAsOwned.delete(target)
    for (const ref of ownerRefs) {
      const owner = ref.deref()
      const ownerWrapper = owner && wrappers.get(owner)?.deref()
      if (ownerWrapper) tether(ownerWrapper, wrapper)
    }
  }
}

/** Wrap a value in a transparent proxy so it can be GC'd independently.
 *
 *  For objects: creates a Proxy that forwards all operations and tethers any
 *  object returned by a method call to the wrapper (see keepWrapperAlive).
 *  For functions: creates a wrapper function that forwards calls and copies properties. */
function wrapProxy<T extends object>(target: T): T {
  if (typeof target === 'function') {
    const wrapper = (...args: unknown[]) => {
      const result = (target as Function)(...args)
      tether(result, wrapper)
      return result
    }
    Object.assign(wrapper, target)
    registerWrapper(target, wrapper)
    return wrapper as unknown as T
  }

  const forwarders = new Map<
    PropertyKey,
    {
      property: Function
      forward: (...args: unknown[]) => unknown
    }
  >()
  const wrapper: T = new Proxy({} as T, {
    get(_proxy, prop) {
      const property = Reflect.get(target, prop, target)
      if (typeof property !== 'function') {
        return isObjectOrFunction(property) ? (wrappers.get(property)?.deref() ?? property) : property
      }
      // One forwarder per method, so identity holds like on the target; it
      // tethers any returned object to the wrapper.
      const cached = forwarders.get(prop)
      if (cached?.property === property) return cached.forward
      const forward = (...args: unknown[]) => {
        const result = property.apply(target, args)
        tether(result, wrapper)
        return result
      }
      forwarders.set(prop, { property, forward })
      return forward
    },
    set(_proxy, prop, value) {
      return Reflect.set(target, prop, value, target)
    },
    has(_proxy, prop) {
      return Reflect.has(target, prop)
    },
    ownKeys() {
      return Reflect.ownKeys(target)
    },
    getOwnPropertyDescriptor(_proxy, prop) {
      const descriptor = Reflect.getOwnPropertyDescriptor(target, prop)
      if (!descriptor) return descriptor
      return { ...descriptor, configurable: true }
    },
    getPrototypeOf() {
      return Reflect.getPrototypeOf(target)
    },
  })
  registerWrapper(target, wrapper)
  return wrapper
}

/** Pin `wrapper` to live as long as `derived` does (via WeakMap). */
function tether(derived: unknown, wrapper: unknown): void {
  if (!isObjectOrFunction(derived)) return
  if (keepWrapperAlive.get(derived) === null) return
  keepWrapperAlive.set(derived, wrapper)
  // A synchronous array return, such as `tee()`'s branches, hands out each element.
  if (Array.isArray(derived)) for (const value of derived) tether(value, wrapper)
}

/** Pin the wrapper over `target`, if it has one, to live as long as `derived` does,
 *  as a value a method of it returns. */
function tetherTo(derived: object, target: object): void {
  const wrapper = wrappers.get(target)?.deref()
  if (wrapper) tether(derived, wrapper)
}

/** Pin `ownerTarget`'s wrapper to keep `ownedTarget`'s wrapper alive, regardless of which target is wrapped first. */
function tetherWrapperTo(ownerTarget: object, ownedTarget: object): void {
  const owner = wrappers.get(ownerTarget)?.deref()
  const owned = wrappers.get(ownedTarget)?.deref()
  if (owner && owned) {
    tether(owner, owned)
    return
  }
  if (!owner) {
    let list = pendingAsOwner.get(ownerTarget)
    if (!list) pendingAsOwner.set(ownerTarget, (list = []))
    list.push(new WeakRef(ownedTarget))
  }
  if (!owned) {
    let list = pendingAsOwned.get(ownedTarget)
    if (!list) pendingAsOwned.set(ownedTarget, (list = []))
    list.push(new WeakRef(ownerTarget))
  }
}

/** `derived` never pins a wrapper: a terminal child no longer owns its parent's lifetime. */
function untether(derived: object): void {
  keepWrapperAlive.set(derived, null)
}

/** Pin `wrapper` to live as long as the async generator `promise` may resolve to, which `await` hands out without the
 *  wrapper. */
function tetherResolved(promise: Promise<unknown>, wrapper: object): void {
  // Held weakly till then: a promise nobody awaits lets its wrapper go
  const wrapperRef = new WeakRef(wrapper)
  promise.then(
    (value) => {
      const liveWrapper = wrapperRef.deref()
      if (liveWrapper && isAsyncGenerator(value)) tether(value, liveWrapper)
    },
    () => {},
  )
}
