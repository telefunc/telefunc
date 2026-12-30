export { ListType }

import type { Check } from './Check.js'
import { Mismatch } from './Mismatch.js'
import { CompoundType, type Part, type Type } from './Type.js'

/** `rest` is the type of each element between `first` and `last`. */
type ListTypes = { first: readonly Type[]; rest?: Type; last?: readonly Type[] }

/** An array or a tuple */
class ListType extends CompoundType<ListTypes> {
  readonly name = 'array'

  fits(value: unknown): value is unknown[] {
    return Array.isArray(value)
  }

  check(value: unknown, check: Check): Mismatch | undefined {
    if (!this.fits(value)) return new Mismatch(value, this)
    const length = this.getLength(value)
    for (let i = 0; i < length; i++) {
      const refusal = checkElement(value[i], this.getType(i, length), check)
      if (refusal) return refusal.at(i)
    }
    return undefined
  }

  getParts(value: unknown): Part[] {
    if (!this.fits(value)) return []
    const length = this.getLength(value)
    const parts: Part[] = []
    for (const [i, element] of value.entries()) {
      const type = this.getType(i, length)
      if (type) parts.push([type, element])
    }
    return parts
  }

  /** The type of the element at `i` of a list whose `getLength()` is `length` */
  getType(i: number, length: number): Type | undefined {
    const { first, rest, last = [] } = this.inner
    if (i < first.length) return first[i]
    const lastStart = length - last.length
    if (i >= lastStart) return last[i - lastStart]
    return rest
  }

  /** With the elements that `list` lacks: they count as `undefined`. */
  getLength(list: unknown[]): number {
    const { first, last = [] } = this.inner
    return Math.max(list.length, first.length + last.length)
  }
}

function checkElement(element: unknown, type: Type | undefined, check: Check): Mismatch | undefined {
  if (type) return type.check(element, check)
  // `onSave(todo, undefined)` is as good as `onSave(todo)`
  if (element === undefined) return undefined
  return new Mismatch(element)
}
