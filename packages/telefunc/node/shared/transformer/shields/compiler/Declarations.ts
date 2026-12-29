export { Declarations }
export type { Field }

import { SyntaxKind, type Declaration } from 'typescript/ast'
import { isCallExpression, isParameterDeclaration, isVariableDeclaration } from 'typescript/ast/is'
import { getCombinedModifierFlags } from 'typescript/ast/utils'
import {
  ModifierFlags,
  SymbolFlags,
  type NodeHandle,
  type Program as Compiled,
  type Symbol,
  type Type,
} from 'typescript/async'
import { getOrCreate } from '../../../../../utils/getOrCreate.js'

/** These can be `private`: a parameter of a constructor too, as `constructor(private id: string) {}`. */
const CLASS_MEMBERS = new Set([
  SyntaxKind.PropertyDeclaration,
  SyntaxKind.MethodDeclaration,
  SyntaxKind.GetAccessor,
  SyntaxKind.SetAccessor,
  SyntaxKind.Parameter,
])

type Field = { symbol: Symbol; type: Type }

/** What the code that declares a field, a parameter or a telefunction says beside its type */
class Declarations {
  private readonly files = new Map<string, Promise<unknown>>()
  private readonly libraryFiles = new Map<string, Promise<boolean>>()

  constructor(private readonly compiled: Compiled) {}

  /** Without symbol keys, private fields, and JavaScript's own methods such as `then()` */
  async filterPublic(fields: readonly Field[]): Promise<Field[]> {
    const arePublic = await Promise.all(fields.map(({ symbol }) => this.isPublic(symbol)))
    return fields.filter((_, i) => arePublic[i])
  }

  private async isPublic({ escapedName, flags, valueDeclaration }: Symbol): Promise<boolean> {
    // The names of symbol keys start with `__@`, and those of `#private` fields with `__#`
    if (escapedName.startsWith('__@') || escapedName.startsWith('__#')) return false
    if (!valueDeclaration) return true
    if (flags & SymbolFlags.Method && (await this.isOfLibrary(valueDeclaration.path))) return false
    if (!CLASS_MEMBERS.has(valueDeclaration.kind)) return true
    const declaration = await this.resolve(valueDeclaration)
    if (!declaration) return true
    return !(getCombinedModifierFlags(declaration) & ModifierFlags.NonPublicAccessibilityModifier)
  }

  /** `(a = 1)`: a page can leave out `a`, but its type is `number`. */
  async hasDefault({ valueDeclaration }: Symbol): Promise<boolean> {
    const declaration = await this.resolve(valueDeclaration)
    if (!declaration || !isParameterDeclaration(declaration)) return false
    return declaration.initializer !== undefined
  }

  /** `export const onSave = shield(...)`: `shield` is the type of our function. */
  async isShielded({ valueDeclaration }: Symbol, shield: Type): Promise<boolean> {
    const declaration = await this.resolve(valueDeclaration)
    if (!declaration || !isVariableDeclaration(declaration)) return false
    const { initializer } = declaration
    if (!initializer || !isCallExpression(initializer)) return false
    const called = await this.compiled.getProject().checker.getTypeAtLocation(initializer.expression)
    return called.id === shield.id
  }

  /** Each question for a declaration gets its whole file, unless it's there already. So one is asked first for each file:
   *  a file can have thousands. */
  private async resolve(declaration: NodeHandle<Declaration> | undefined): Promise<Declaration | undefined> {
    if (!declaration) return undefined
    await getOrCreate(this.files, declaration.path, () => declaration.resolve())
    return declaration.resolve()
  }

  private isOfLibrary(file: string): Promise<boolean> {
    return getOrCreate(this.libraryFiles, file, async () => {
      const metadata = await this.compiled.getSourceFileMetadata(file)
      return metadata?.isDefaultLibrary === true
    })
  }
}
