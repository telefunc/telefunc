export { getExportList, getNames }

import type {
  BindingPattern,
  BindingRestElement,
  Declaration,
  ExportDefaultDeclarationKind,
  ExportNamedDeclaration,
  ModuleExportName,
} from 'oxc-parser'
import { assert, assertUsage } from '../../../utils/assert.js'
import { parseModule } from '../parseModule.js'

type ExportList = { exportName: string; localName: string | null }[]

/** The values that a `.telefunc.js` file exports. */
function getExportList(src: string, filePath: string, body = parseModule(src, filePath).program.body): ExportList {
  return body.flatMap((statement) => {
    if (statement.type === 'ExportDefaultDeclaration') return getDefaultExport(statement.declaration)
    if (statement.type !== 'ExportNamedDeclaration' && statement.type !== 'ExportAllDeclaration') return []
    if (statement.exportKind === 'type') return []
    if (statement.type === 'ExportNamedDeclaration' && !statement.source) return getNamedExports(statement)
    const exportsTypesOnly = statement.type === 'ExportNamedDeclaration' && getNamedExports(statement).length === 0
    const text = src.slice(statement.start, statement.end)
    // A re-export creates no local binding for the generated code to reference.
    assertUsage(
      exportsTypesOnly,
      `The telefunc file ${filePath} contains \`${text}\` which isn't supported — ` +
        'define telefunctions in the .telefunc file itself instead of re-exporting them. ' +
        'If you have a use case for re-exports, comment at https://github.com/telefunc/telefunc/issues/462',
    )
    return []
  })
}

/** None for a type, nor for the signatures of an overloaded function. */
function getDefaultExport(declaration: ExportDefaultDeclarationKind): ExportList {
  if (declaration.type === 'TSInterfaceDeclaration' || declaration.type === 'TSDeclareFunction') return []
  if (declaration.type === 'Identifier') return [{ exportName: 'default', localName: declaration.name }]
  if (declaration.type !== 'FunctionDeclaration' && declaration.type !== 'ClassDeclaration') {
    return [{ exportName: 'default', localName: null }]
  }
  return [{ exportName: 'default', localName: declaration.id?.name ?? null }]
}

function getNamedExports({ declaration, specifiers }: ExportNamedDeclaration): ExportList {
  if (declaration) return getDeclaredNames(declaration).map((name) => ({ exportName: name, localName: name }))
  return specifiers
    .filter(({ exportKind }) => exportKind !== 'type')
    .map(({ exported, local }) => ({ exportName: toText(exported), localName: toText(local) }))
}

/** None for a type, nor for the signatures of an overloaded function. */
function getDeclaredNames(declaration: Declaration): string[] {
  if (declaration.type === 'VariableDeclaration') return declaration.declarations.flatMap(({ id }) => getNames(id))
  if (declaration.type !== 'FunctionDeclaration' && declaration.type !== 'ClassDeclaration') return []
  assert(declaration.id)
  return [declaration.id.name]
}

/** Several for `const { onFoo, onBar } = createTelefunctions()`. */
function getNames(pattern: BindingPattern | BindingRestElement): string[] {
  switch (pattern.type) {
    case 'Identifier':
      return [pattern.name]
    case 'AssignmentPattern':
      return getNames(pattern.left)
    case 'RestElement':
      return getNames(pattern.argument)
    case 'ArrayPattern':
      return pattern.elements.filter((element) => element !== null).flatMap(getNames)
    case 'ObjectPattern':
      return pattern.properties.flatMap((property) => {
        if (property.type === 'RestElement') return getNames(property)
        return getNames(property.value)
      })
  }
}

function toText(name: ModuleExportName): string {
  if (name.type === 'Literal') return name.value
  return name.name
}
