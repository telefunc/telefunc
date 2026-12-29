export { ListType }

import type { Check } from './Check.js'
import { Refusal } from './Refusal.js'
import { CompoundType, type Part, type Type } from './Type.js'

/** `rest` is the type of each element between `first` and `last`. */
type ListTypes = { first: readonly Type[]; rest?: Type; last?: readonly Type[] }

/** An array or a tuple */
class ListType extends CompoundType<ListTypes> {
  readonly name = 'array'

  fits(value: unknown): boolean {
    return Array.isArray(value)
  }

  read(value: unknown, check: Check): unknown {
    if (!Array.isArray(value)) return new Refusal(value, this)
    const { first, last = [] } = this.inner
    const length = Math.max(value.length, first.length + last.length)
    let output = value
    for (let i = 0; i < length; i++) {
      const read = readElement(value[i], this.getType(i, length), check)
      if (read instanceof Refusal) return read.at(i)
      if (Object.is(read, value[i])) continue
      if (output === value) output = [...value]
      output[i] = read
    }
    return output
  }

  getParts(value: unknown): Part[] {
    if (!Array.isArray(value)) return []
    const parts: Part[] = []
    for (const [i, element] of value.entries()) {
      const type = this.getType(i, value.length)
      if (type) parts.push([type, element])
    }
    return parts
  }

  private getType(i: number, length: number): Type | undefined {
    const { first, rest, last = [] } = this.inner
    if (i < first.length) return first[i]
    const lastStart = length - last.length
    if (i >= lastStart) return last[i - lastStart]
    return rest
  }
}

function readElement(element: unknown, type: Type | undefined, check: Check): unknown {
  if (type) return type.read(element, check)
  // `onSave(todo, undefined)` is as good as `onSave(todo)`
  if (element === undefined) return undefined
  return new Refusal(element)
}
