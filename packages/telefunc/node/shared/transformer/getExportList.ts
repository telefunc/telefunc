export { getExportList }
export type { ExportList }

import { ts } from 'ts-morph'
import { assert, assertUsage } from '../../../utils/assert.js'
import { parseModule } from '../parseModule.js'

type ExportList = { exportName: string; localName: string | null }[]

const { SyntaxKind } = ts

/** The values that a `.telefunc.js` file exports. */
function getExportList(src: string, filePath: string): ExportList {
  const file = parseModule(src, filePath)
  return file.statements.flatMap((statement) => {
    if (!ts.isExportDeclaration(statement)) return getDeclaredExports(statement)
    assertNoReExport(statement, file)
    return getListedExports(statement)
  })
}

// `export { onFoo } from './impl.js'` creates no local binding the generated code (telefunction
// decoration, shield()) could reference — the telefunction would crash at runtime instead of getting
// registered. Not worth supporting (https://github.com/telefunc/telefunc/issues/462) => usage error.
// Type-only re-exports (`export type { T } from './impl.js'`) are fine.
function assertNoReExport(statement: ts.ExportDeclaration, file: ts.SourceFile) {
  assertUsage(
    !statement.moduleSpecifier || statement.isTypeOnly,
    `The telefunc file ${file.fileName} contains \`${statement.getText(file)}\` which isn't supported — define telefunctions in the .telefunc file itself instead of re-exporting them. If you have a use case for re-exports, comment at https://github.com/telefunc/telefunc/issues/462`,
  )
}

/** Those of `export { onFoo, onBar as onBaz }`. */
function getListedExports({ isTypeOnly, exportClause }: ts.ExportDeclaration): ExportList {
  if (isTypeOnly || !exportClause || !ts.isNamedExports(exportClause)) return []
  return exportClause.elements
    .filter((specifier) => !specifier.isTypeOnly)
    .map(({ name, propertyName }) => ({ exportName: name.text, localName: (propertyName ?? name).text }))
}

/** Those of `export function onFoo() {}`. */
function getDeclaredExports(statement: ts.Statement): ExportList {
  if (ts.isExportAssignment(statement)) return [{ exportName: 'default', localName: null }]
  if (!ts.canHaveModifiers(statement)) return []
  const modifiers = ts.getModifiers(statement)?.map(({ kind }) => kind) ?? []
  if (!modifiers.includes(SyntaxKind.ExportKeyword) || modifiers.includes(SyntaxKind.DeclareKeyword)) return []
  if (ts.isVariableStatement(statement)) {
    const names = statement.declarationList.declarations.flatMap(getNames)
    return names.map((name) => ({ exportName: name, localName: name }))
  }
  if (!ts.isFunctionDeclaration(statement) && !ts.isClassDeclaration(statement)) return []
  // The signatures of an overloaded function have no body
  if (ts.isFunctionDeclaration(statement) && !statement.body) return []
  const localName = statement.name?.text ?? null
  if (modifiers.includes(SyntaxKind.DefaultKeyword)) return [{ exportName: 'default', localName }]
  assert(localName)
  return [{ exportName: localName, localName }]
}

/** Several for `const { onFoo, onBar } = createTelefunctions()`. */
function getNames({ name }: ts.VariableDeclaration | ts.BindingElement): string[] {
  if (ts.isIdentifier(name)) return [name.text]
  return [...name.elements].filter(ts.isBindingElement).flatMap(getNames)
}
