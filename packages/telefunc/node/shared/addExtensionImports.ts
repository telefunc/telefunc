export { addExtensionImports }

import { ts } from 'ts-morph'
import { isTypeScriptFile } from '../../utils/isTypeScriptFile.js'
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
  const imports = getImports(code, id)
  const extensionImports = getExtensionImports(id, imports, extensions, isServerCompile)
  if (extensionImports.length === 0) return undefined
  const { magicString, getMagicStringResult } = getMagicString(code, id)
  for (const specifier of extensionImports) magicString.append(`\nimport '${specifier}';`)
  return getMagicStringResult()
}

/** What the module imports, also with `export … from` and `import()`. In TypeScript, without what only types need. */
function getImports(code: string, id: string): string[] {
  if (!isTypeScriptFile(id)) return getSpecifiers(parseModule(code, id))
  let imports: string[] = []
  const readImports = (file: ts.SourceFile) => {
    imports = getSpecifiers(file)
    return file
  }
  ts.transpileModule(code, {
    // TypeScript would turn the imports of a `.cts` file into `require()`
    fileName: id.replace(/\.cts$/, '.ts'),
    compilerOptions: { target: ts.ScriptTarget.ESNext, module: ts.ModuleKind.ESNext, jsx: ts.JsxEmit.Preserve },
    transformers: { after: [() => readImports] },
  })
  return imports
}

function getSpecifiers(file: ts.SourceFile): string[] {
  const specifiers: string[] = []
  // Not recursive: minified code can nest thousands of expressions
  const nodes: ts.Node[] = [file]
  for (const node of nodes) {
    const specifier = getSpecifier(node)
    if (specifier && ts.isStringLiteralLike(specifier)) specifiers.push(specifier.text)
    ts.forEachChild(node, (child) => {
      nodes.push(child)
    })
  }
  return specifiers
}

function getSpecifier(node: ts.Node): ts.Expression | undefined {
  if (ts.isImportDeclaration(node) || ts.isExportDeclaration(node)) return node.moduleSpecifier
  if (ts.isCallExpression(node) && node.expression.kind === ts.SyntaxKind.ImportKeyword) return node.arguments[0]
}
