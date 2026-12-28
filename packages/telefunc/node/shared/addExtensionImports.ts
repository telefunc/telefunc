export { addExtensionImports }

import { ts } from 'ts-morph'
import { getExtensionImports, type Extensions } from './extensionImports.js'
import { getMagicString } from './getMagicString.js'
import { parseModule } from './parseModule.js'

/**
 * Prepend the extension imports that the module's imports of Telefunc call for, see `getExtensionImports()`.
 * They are added to the first line of code, so that the module's lines don't move.
 */
function addExtensionImports(code: string, id: string, extensions: Extensions, isServerCompile: boolean) {
  if ((extensions.client.length === 0 && extensions.server.length === 0) || !code.includes('telefunc')) {
    return undefined
  }
  const file = parseModule(code, id)
  const extensionImports = getExtensionImports(id, getImports(file), extensions, isServerCompile)
  if (extensionImports.length === 0) return undefined
  const { magicString, getMagicStringResult } = getMagicString(code, id)
  const imports = extensionImports.map((specifier) => `import '${specifier}';`).join('')
  magicString.appendLeft(getCodeStart(file), imports)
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
  if (ts.isImportDeclaration(node) || ts.isExportDeclaration(node)) return node.moduleSpecifier
  if (ts.isCallExpression(node) && node.expression.kind === ts.SyntaxKind.ImportKeyword) return node.arguments[0]
}

/** After the hashbang, comments and directives (e.g. 'use client') that must stay at the top of the module. */
function getCodeStart(file: ts.SourceFile): number {
  const statement = file.statements.find((statement) => !isDirective(statement))
  return statement?.getStart(file) ?? file.end
}

function isDirective(statement: ts.Statement): boolean {
  return ts.isExpressionStatement(statement) && ts.isStringLiteral(statement.expression)
}
