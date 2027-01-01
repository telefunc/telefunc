export { addExtensionImports, findExtensionImports }

import { getExtensionImports, type Extensions } from './extensionImports.js'
import { getMagicString } from './getMagicString.js'
import { parseModule } from './parseModule.js'

/**
 * Append the extension imports that the module's imports of Telefunc call for, see `getExtensionImports()`.
 * At the end, neither the module's lines move nor what it imports loads in another order.
 */
function addExtensionImports(code: string, id: string, extensions: Extensions, isServerCompile: boolean) {
  const extensionImports = findExtensionImports(code, id, extensions, isServerCompile)
  if (extensionImports.length === 0) return undefined
  const { magicString, getMagicStringResult } = getMagicString(code, id)
  for (const specifier of extensionImports) magicString.append(`\nimport '${specifier}';`)
  return getMagicStringResult()
}

function findExtensionImports(code: string, id: string, extensions: Extensions, isServerCompile: boolean): string[] {
  if (extensions.client.length === 0 && extensions.server.length === 0) return []
  if (!code.includes('telefunc')) return []
  return getExtensionImports(id, getImports(code, id), extensions, isServerCompile)
}

/** What the module imports, also with `export … from` and `import()`, without the imports of types. */
function getImports(code: string, id: string): string[] {
  const { staticImports, staticExports, dynamicImports } = parseModule(code, id).module
  const imports: string[] = []
  for (const { moduleRequest, entries } of staticImports) {
    if (entries.length === 0 || entries.some(({ isType }) => !isType)) imports.push(moduleRequest.value)
  }
  for (const { moduleRequest, isType } of staticExports.flatMap(({ entries }) => entries)) {
    if (moduleRequest && !isType) imports.push(moduleRequest.value)
  }
  for (const { moduleRequest } of dynamicImports) {
    // Without the quotes
    imports.push(code.slice(moduleRequest.start + 1, moduleRequest.end - 1))
  }
  return imports
}
