export { FunctionReader }

import { TypeFlags, type Signature, type Symbol, type Type } from 'typescript/async'
import { getAt } from '../../../../../utils/getAt.js'
import type { Argument, Entry, Ref } from '../../../../server/shield/types/TypeTable.js'
import { inside, type At, type FoundTypes } from './FoundTypes.js'
import { getConstraint } from './getConstraint.js'
import type { ListReader } from './ListReader.js'
import type { Program } from './Program.js'

/** Reads what functions take and answer, by their signatures: an overloaded function has several. */
class FunctionReader {
  constructor(
    private readonly program: Program,
    private readonly found: FoundTypes,
    private readonly lists: ListReader,
  ) {}

  /** The page supplies arguments to a returned function and answers to a callback. */
  async read(signatures: readonly Signature[], at: At): Promise<Entry | Ref> {
    if (at.position === 'message') return 'function'
    const message: At = { ...at, position: 'message' }
    if (at.position === 'returned') {
      const args = await this.readArguments(signatures, message)
      return { kind: 'shielded', value: 'function', shields: { args } }
    }
    const answer = await this.readAnswers(signatures, message)
    return { kind: 'shielded', value: 'function', shields: { return: answer } }
  }

  async readArguments(signatures: readonly Signature[], at: At): Promise<Ref> {
    const lists = await Promise.all(signatures.map((signature) => this.readParameters(signature, at)))
    return this.found.addUnion(lists.flat(), at)
  }

  async readAnswers(signatures: readonly Signature[], at: At): Promise<Ref> {
    const answers = signatures.map((signature) => this.readAnswer(signature, inside(at, '(return)')))
    return this.found.addUnion(await Promise.all(answers), at)
  }

  private async readParameters(signature: Signature, at: At): Promise<Ref[]> {
    const parameters = await signature.getParameters()
    if (!signature.hasRestParameter) {
      const first = await this.readFirst(parameters, at)
      return [this.found.addEntry({ kind: 'list', first }, at)]
    }
    const first = await this.readFirst(parameters.slice(0, -1), at)
    const rest = getAt(parameters, parameters.length - 1)
    const restType = await this.program.checker.getTypeOfSymbol(rest)
    return this.readLists(restType, at, first)
  }

  private async readFirst(parameters: readonly Symbol[], at: At): Promise<Argument[]> {
    if (parameters.length === 0) return []
    const { checker, declarations } = this.program
    const [types, defaults] = await Promise.all([
      checker.getTypeOfSymbol(parameters),
      Promise.all(parameters.map((parameter) => declarations.hasDefault(parameter))),
    ])
    const keys = types.map((type, i) => {
      if (type.isTypeParameter() && defaults[i] === false) return type.id
    })
    const hasKey = keys.some((key) => key !== undefined)
    const refs = types.map(async (type, i) => {
      const argument = inside(at, String(i))
      const optional = getAt(defaults, i)
      if (hasKey) {
        const indexed = await this.readIndexed(type, keys.slice(0, i), argument, optional)
        if (indexed) return indexed
      }
      const ref = await this.found.add(type, argument)
      if (optional) return this.found.addUnion([ref, 'undefined'], at)
      return ref
    })
    return Promise.all(refs)
  }

  /** `User[K]`, or `User[K] | null`, with a separate argument of type `K`. */
  private async readIndexed(type: Type, keys: (number | undefined)[], at: At, optional: boolean) {
    let members: readonly Type[] = [type]
    if (type.isUnionType()) members = await type.getTypes()
    const dependent = members.filter((member) => member.isIndexedAccessType() || member.isSubstitutionType())
    if (dependent.length !== 1) return
    let indexed: Type = getAt(dependent, 0)
    const others = members.filter((member) => member !== indexed)
    if (indexed.isSubstitutionType()) indexed = await indexed.getBaseType()
    if (!indexed.isIndexedAccessType()) return
    let index = await indexed.getIndexType()
    if (index.isSubstitutionType()) index = await index.getBaseType()
    if (!index.isTypeParameter()) return
    const key = keys.indexOf(index.id)
    if (key < 0 || key !== keys.lastIndexOf(index.id)) return
    const constraint = await index.getConstraint()
    if (!constraint?.isUnionType()) return
    const names = new Set<string>()
    for (const member of await constraint.getTypes()) {
      // A page can't send a symbol, such as the key of a brand.
      if (member.flags & TypeFlags.ESSymbolLike) continue
      if (!member.isStringLiteralType() && !member.isNumberLiteralType()) return
      names.add(String(member.value))
    }
    const object = await indexed.getObjectType()
    if (object.isTypeParameter()) return
    const { checker } = this.program
    const properties = await checker.getPropertiesOfType(object)
    const fields = properties.filter((property) => names.has(property.name))
    if (fields.length !== names.size) return
    this.found.addFiles(fields)
    const [types, otherRefs] = await Promise.all([
      checker.getTypeOfSymbol(fields),
      Promise.all(others.map((other) => this.found.add(other, at))),
    ])
    if (optional) otherRefs.push('undefined')
    const refs = fields.map(async ({ name }, i): Promise<[string, Ref]> => {
      const ref = await this.found.add(getAt(types, i), at)
      return [name, this.found.addUnion([ref, ...otherRefs], at)]
    })
    return { key, fields: Object.fromEntries(await Promise.all(refs)) }
  }

  /** The lists that start with `first` and go on as `type`: several for `...args: [string] | [number, number]`. */
  private async readLists(type: Type, at: At, first: Argument[]): Promise<Ref[]> {
    const list = await getConstraint(type, this.program)
    if (typeof list === 'string') return [this.found.giveUp(type, at, list)]
    // `(...args: never)` can't be called.
    if (list.flags & TypeFlags.Never) return []
    if (!list.isUnionType()) {
      const entry = await this.lists.read(list, at, first)
      return [this.found.addEntry(entry, at)]
    }
    const members = await list.getTypes()
    const lists = await Promise.all(members.map((member) => this.readLists(member, at, first)))
    return lists.flat()
  }

  private async readAnswer(signature: Signature, at: At): Promise<Ref> {
    const type = await signature.getReturnType()
    // TypeScript lets a function that returns a value be passed as `() => void`.
    if (type.flags & TypeFlags.Void) return 'any'
    const awaited = await this.program.checker.getAwaitedType(type)
    return this.found.add(awaited ?? type, at)
  }
}
