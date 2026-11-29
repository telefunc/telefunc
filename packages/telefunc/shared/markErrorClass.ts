export { markErrorClass }

import { hasProp } from '../utils/hasProp.js'

/** Marks `errorClass`'s prototype as Telefunc's `kind` of error and makes `instanceof errorClass` read that mark, so an
 *  error made by another copy of Telefunc (a Vite dev server loads one beside Node's) answers for this copy's class and
 *  its ancestors. An app's own subclass, which inherits the check, answers by its prototype chain, as any class does.
 *  `kind` is the name the class is exported as. */
function markErrorClass(errorClass: { prototype: object }, kind: string): void {
  const mark = Symbol.for(`telefunc.${kind}`)
  Object.defineProperty(errorClass.prototype, mark, { value: true })
  Object.defineProperty(errorClass, Symbol.hasInstance, {
    value(this: unknown, thing: unknown): boolean {
      if (this !== errorClass) return Function.prototype[Symbol.hasInstance].call(this, thing)
      return hasProp(thing, mark)
    },
  })
}
