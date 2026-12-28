export { addExtensionImports }

import { ts } from 'ts-morph'
import { getExtensionImports, type Extensions } from './extensionImports.js'
import { getMagicString } from './getMagicString.js'
import { parseModule } from './parseModule.js'

/**
 * Append the extension imports that the module's imports of Telefunc call for, see `getExtensionImports()`.
 * At the end, neither the module's lines move nor what it imports loads in another order.
 */
function addExtensionImports(code: string, id: string, extensions: Extensions, isServerCompile: boolean) {
  if ((extensions.client.length === 0 && extensions.server.length === 0) || !code.includes('telefunc')) {
    return undefined
  }
  const imports = getImports(parseModule(code, id))
  const extensionImports = getExtensionImports(id, imports, extensions, isServerCompile)
  if (extensionImports.length === 0) return undefined
  const { magicString, getMagicStringResult } = getMagicString(code, id)
  for (const specifier of extensionImports) magicString.append(`\nimport '${specifier}';`)
  return getMagicStringResult()
}

/** What the module imports, also with `export … from` and `import()`. */
function getImports(file: ts.SourceFile): string[] {
  const imports: string[] = []
  // Not recursive: minified code can nest thousands of expressions
  const nodes: ts.Node[] = [file]
  for (const node of nodes) {
    const specifier = getSpecifier(node)
    if (specifier && ts.isStringLiteralLike(specifier)) imports.push(specifier.text)
    ts.forEachChild(node, (child) => {
      nodes.push(child)
    })
  }
  return imports
}

function getSpecifier(node: ts.Node): ts.Expression | undefined {
  if (ts.isImportDeclaration(node) && !isErased(node.importClause)) return node.moduleSpecifier
  if (ts.isExportDeclaration(node) && !node.isTypeOnly) return node.moduleSpecifier
  if (ts.isCallExpression(node) && node.expression.kind === ts.SyntaxKind.ImportKeyword) return node.arguments[0]
}

/** Whether TypeScript removes the import, as with `import type { A }` and `import { type A }`. */
function isErased(clause: ts.ImportClause | undefined): boolean {
  if (!clause) return false
  if (clause.isTypeOnly) return true
  const { name, namedBindings } = clause
  if (name || !namedBindings || !ts.isNamedImports(namedBindings)) return false
  return namedBindings.elements.every(({ isTypeOnly }) => isTypeOnly)
}
