export { MappedReader }

import { all, TypeFlags, type MappedType, type Type } from 'typescript/sync'
import type { Ref } from '../../../../server/shield/types/TypeTable.js'
import type { Program, Questions } from './Program.js'
import { inside, type At, type TypeQueue } from './TypeQueue.js'

/** `indexes` are the types of keys and of their values, as in a table entry. */
type Fields = { fields: Record<string, Ref>; indexes: [Ref, Ref][] }

/** The type of a field: `User[Key] | null` is of the `source` `User`, or `null` for any key. */
type FieldType = { source: Type | undefined; forAll: Type[] }

/** Finds the fields whose keys a type parameter decides, as in `Pick<User, Key>`: TypeScript lists none. As a page
 *  chooses the keys, it may leave out any. */
class MappedReader {
  constructor(
    private readonly program: Program,
    private readonly queue: TypeQueue,
  ) {}

  /** None if TypeScript lists all fields. Several for `Partial<Tables[Name]>`: it's the `Partial` of one of the tables. */
  *read(type: Type, at: At): Questions<Fields[]> {
    if (type.isMappedType()) return yield* this.readMapped(type, at)
    if (!type.isIntersectionType()) return []
    // `Pick<User, Key> & { by: string }`
    for (const member of yield* type.getTypes.gen()) {
      const found = yield* this.read(member, at)
      if (found.length > 0) return found
    }
    return []
  }

  private *readMapped(type: MappedType, at: At): Questions<Fields[]> {
    const keyType = yield* type.getConstraintType.gen()
    if (!(keyType.flags & TypeFlags.Instantiable)) return []
    const keys = yield* getMembers(yield* this.program.getConstraint(keyType))
    const names = keys.map(getName).filter((name) => name !== undefined)
    const { source, forAll } = yield* this.getFieldType(type)
    if (names.length === keys.length) return [yield* this.readFields(names, { source, forAll }, at)]
    if (!source) {
      const value = this.queue.add(yield* type.getTemplateType.gen(), inside(at, '[]'))
      return [{ fields: {}, indexes: keys.map((key) => [this.queue.addKey(key, at), value]) }]
    }
    // TypeScript lists the fields of a single source
    if (!source.isUnionType()) return []
    const found: Fields[] = []
    for (const member of yield* source.getTypes.gen()) {
      const properties = yield* this.program.checker.getPropertiesOfType.gen(member)
      const allNames = properties.map(({ name }) => name)
      found.push(yield* this.readFields(allNames, { source: member, forAll }, at))
    }
    return found
  }

  /** `Partial<Pick<User, Key>>` has the source of the `Pick`. `outer` are the types passed on the way to it: a type can be
   *  its own source, as in `T extends { [Key in keyof T]: T[Key] }`. */
  private *getFieldType(type: MappedType, outer: number[] = []): Questions<FieldType> {
    const [key, template] = yield* all(type.getTypeParameter.gen(), type.getTemplateType.gen())
    const found: FieldType = { source: undefined, forAll: [] }
    for (const member of yield* getMembers(template)) {
      const source = yield* this.findSource(member, key)
      if (!source || outer.includes(source.id)) {
        found.forAll.push(member)
        continue
      }
      if (!source.isMappedType()) {
        found.source = source
        continue
      }
      const inner = yield* this.getFieldType(source, [...outer, type.id])
      found.source = inner.source
      found.forAll.push(...inner.forAll)
    }
    return found
  }

  /** `User` for `User[Key]` */
  private *findSource(type: Type, key: Type): Questions<Type | undefined> {
    if (!type.isIndexedAccessType()) return undefined
    const [source, index] = yield* all(type.getObjectType.gen(), type.getIndexType.gen())
    if (index.id !== key.id) return undefined
    return yield* this.program.getConstraint(source)
  }

  private *readFields(names: string[], { source, forAll }: FieldType, at: At): Questions<Fields> {
    const { checker } = this.program
    const fields: [string, Ref][] = []
    for (const name of names) {
      const types = [...forAll]
      const own = source && (yield* checker.getTypeOfPropertyOfType.gen(source, name))
      if (own) types.push(own)
      const refs = types.map((type) => this.queue.add(type, inside(at, name)))
      fields.push([name, this.queue.addUnion([...refs, 'undefined'], at.position)])
    }
    return { fields: Object.fromEntries(fields), indexes: [] }
  }
}

function* getMembers(type: Type): Questions<readonly Type[]> {
  if (type.isUnionType()) return yield* type.getTypes.gen()
  return [type]
}

function getName(key: Type): string | undefined {
  if (key.isStringLiteralType() || key.isNumberLiteralType()) return String(key.value)
  return undefined
}
