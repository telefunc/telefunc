export { ListType }

import { CompoundType, type Type } from './Type.js'
import { REFUSED, type Walk } from './Walk.js'

/** `rest` is the type of each element between `first` and `last`. */
type ListParts = { first: readonly Type[]; rest?: Type; last?: readonly Type[] }

/** An array or a tuple */
class ListType extends CompoundType<ListParts> {
  readonly name = 'array'

  fits(value: unknown): boolean {
    return Array.isArray(value)
  }

  read(value: unknown, walk: Walk): unknown {
    if (!Array.isArray(value)) return walk.refuse(value, this)
    const { first, last = [] } = this.parts
    const length = Math.max(value.length, first.length + last.length)
    let output = value
    for (let i = 0; i < length; i++) {
      const read = this.readElement(value[i], this.getType(i, length), walk)
      if (read === REFUSED) return walk.refuseAt(i)
      if (Object.is(read, value[i])) continue
      if (output === value) output = [...value]
      output[i] = read
    }
    return output
  }

  inside(value: object, key: string): readonly Type[] {
    if (!Array.isArray(value)) return []
    const type = this.getType(Number(key), value.length)
    if (type) return [type]
    return []
  }

  private readElement(element: unknown, type: Type | undefined, walk: Walk): unknown {
    if (type) return type.read(element, walk)
    // `onSave(todo, undefined)` is as good as `onSave(todo)`
    if (element === undefined) return undefined
    return walk.refuse(element)
  }

  private getType(i: number, length: number): Type | undefined {
    const { first, rest, last = [] } = this.parts
    if (i < first.length) return first[i]
    const lastStart = length - last.length
    if (i >= lastStart) return last[i - lastStart]
    return rest
  }
}
