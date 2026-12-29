export { Declarations }

import { SyntaxKind } from 'typescript/ast'
import { isCallExpression, isParameterDeclaration, isVariableDeclaration } from 'typescript/ast/is'
import { getCombinedModifierFlags } from 'typescript/ast/utils'
import { ModifierFlags, SymbolFlags, type Symbol, type Type } from 'typescript/sync'
import type { Program, Questions } from './Program.js'

/** These can be `private`: a parameter of a constructor too, as `constructor(private id: string) {}`. */
const CLASS_MEMBERS = new Set([
  SyntaxKind.PropertyDeclaration,
  SyntaxKind.MethodDeclaration,
  SyntaxKind.GetAccessor,
  SyntaxKind.SetAccessor,
  SyntaxKind.Parameter,
])

/** What the code that declares a field, a parameter or a telefunction says beside its type */
class Declarations {
  private readonly shield: Type
  private readonly libraryFiles = new Map<string, boolean>()

  constructor(private readonly program: Program) {
    this.shield = program.getHelperType('Shield')
  }

  /** Without symbol keys, private fields, and JavaScript's own methods such as `then()` */
  *filterPublic(fields: readonly Symbol[]): Questions<Symbol[]> {
    const found: Symbol[] = []
    for (const field of fields) if (yield* this.isPublic(field)) found.push(field)
    return found
  }

  private *isPublic({ escapedName, flags, valueDeclaration }: Symbol): Questions<boolean> {
    // The names of symbol keys start with `__@`, and those of `#private` fields with `__#`
    if (escapedName.startsWith('__@') || escapedName.startsWith('__#')) return false
    if (!valueDeclaration) return true
    if (flags & SymbolFlags.Method && (yield* this.isOfLibrary(valueDeclaration.path))) return false
    if (!CLASS_MEMBERS.has(valueDeclaration.kind)) return true
    const declaration = valueDeclaration.resolve()
    if (!declaration) return true
    return !(getCombinedModifierFlags(declaration) & ModifierFlags.NonPublicAccessibilityModifier)
  }

  /** `(a?: string, b = 1)`: the type of `b` is `number`. */
  isOptional({ valueDeclaration }: Symbol): boolean {
    const declaration = valueDeclaration?.resolve()
    if (!declaration || !isParameterDeclaration(declaration)) return false
    return declaration.questionToken !== undefined || declaration.initializer !== undefined
  }

  /** `export const onSave = shield(...)` */
  isShielded({ valueDeclaration }: Symbol): boolean {
    const declaration = valueDeclaration?.resolve()
    if (!declaration || !isVariableDeclaration(declaration)) return false
    const { initializer } = declaration
    if (!initializer || !isCallExpression(initializer)) return false
    return this.program.checker.getTypeAtLocation(initializer.expression).id === this.shield.id
  }

  private *isOfLibrary(file: string): Questions<boolean> {
    const known = this.libraryFiles.get(file)
    if (known !== undefined) return known
    const metadata = yield* this.program.compiled.getSourceFileMetadata.gen(file)
    const isOfLibrary = metadata?.isDefaultLibrary === true
    this.libraryFiles.set(file, isOfLibrary)
    return isOfLibrary
  }
}
