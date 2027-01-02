export { ListType }

import type { Check } from './Check.js'
import { Mismatch } from './Mismatch.js'
import { CompoundType, type Part, type Type } from './Type.js'

type Item = Type | ((args: unknown[]) => Type | undefined)

/** `rest` is the type of each element between `first` and `last`. */
type ListTypes = { first: readonly Item[]; rest?: Type; last?: readonly Type[] }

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
      const refusal = checkElement(value[i], this.getType(i, value), check)
      if (refusal) return refusal.at(i)
    }
    return undefined
  }

  getParts(value: unknown): Part[] {
    if (!this.fits(value)) return []
    const parts: Part[] = []
    for (const [i, element] of value.entries()) {
      const type = this.getType(i, value)
      if (type) parts.push([type, element])
    }
    return parts
  }

  /** The type of the element at `i` can depend on an earlier argument. */
  getType(i: number, list: unknown[]): Type | undefined {
    const { first, rest, last } = this.inner
    if (i < first.length) {
      const item = first[i]
      if (typeof item === 'function') return item(list)
      return item
    }
    if (last === undefined || last.length === 0) return rest
    const lastStart = this.getLength(list) - last.length
    if (i >= lastStart) return last[i - lastStart]
    return rest
  }

  /** With the elements that `list` lacks: they count as `undefined`. */
  private getLength(list: unknown[]): number {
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
