export { transformTelefuncFileServerSide }

import type MagicString from 'magic-string'
import type { ImportDeclaration, VariableDeclaration } from 'oxc-parser'
import { getExportList, getNames } from './getExportList.js'
import { isTypeScriptFile } from '../../../utils/isTypeScriptFile.js'
import { assertPosixPath } from '../../../utils/path.js'
import { generateShields } from './shields/generateShields.js'
import { isShieldEnabled } from '../../server/serverConfig.js'
import { getMagicString } from '../getMagicString.js'
import { parseModule } from '../parseModule.js'
import { toFileKey } from '../../../utils/toFileKey.js'
import { getExtensions } from '../extensionImports.js'

/** When the host tracks dependencies, tell it which files contributed types. */
async function transformTelefuncFileServerSide(
  src: string,
  id: string,
  appRootDir: string,
  isDev: boolean,
  addDependencies?: (files: string[]) => void,
) {
  assertPosixPath(id)
  assertPosixPath(appRootDir)

  const file = toFileKey(id, appRootDir)
  let types
  if (!isShieldEnabled(isDev)) types = false
  else if (isTypeScriptFile(id)) {
    const app = { root: appRootDir, extensions: getExtensions(appRootDir).server }
    types = await generateShields({ telefuncFile: id, app, addDependencies })
  }

  const { body } = parseModule(src, id).program
  const exports = getExportList(src, id, body)
  const names = new Map(exports.map(({ localName, exportName }) => [localName, exportName]))
  const { magicString, getMagicStringResult } = getMagicString(src, id)
  // Put the checks before the first call, even for a hoisted function, without moving any source lines.
  const parameters = [JSON.stringify(file), JSON.stringify(appRootDir)]
  if (types !== undefined) parameters.push(JSON.stringify(types))
  const setup = [`const __telefunc = __decorateTelefunction(${parameters.join(', ')});`]
  for (const statement of body) {
    if (statement.type === 'ImportDeclaration') {
      wrapImports(statement, names, magicString, setup)
      continue
    }
    let declaration = statement
    if (statement.type === 'ExportNamedDeclaration' || statement.type === 'ExportDefaultDeclaration') {
      const value = statement.declaration
      if (!value) continue
      if (statement.type === 'ExportDefaultDeclaration' && names.has(null)) {
        magicString.appendLeft(value.start, '__telefunc("default", ')
        magicString.appendLeft(value.end, ');')
        continue
      }
      if (value.type !== 'VariableDeclaration' && value.type !== 'FunctionDeclaration') continue
      declaration = value
    }
    if (declaration.type === 'VariableDeclaration') wrapVariables(declaration, names, magicString)
    if (declaration.type !== 'FunctionDeclaration' || !declaration.id) continue
    const name = declaration.id.name
    const exported = names.get(name)
    if (exported) setup.push(`${name} = __telefunc(${JSON.stringify(exported)}, ${name});`)
  }
  const first = body.find((node) => node.type !== 'ExpressionStatement' || !node.directive)
  if (first) magicString.prependLeft(first.start, setup.join(''))
  magicString.append('\nimport { __decorateTelefunction } from "telefunc";')
  for (const { localName, exportName } of exports) {
    if (localName && names.get(localName) !== exportName) {
      magicString.append(`\n__telefunc(${JSON.stringify(exportName)}, ${localName});`)
    }
  }
  return getMagicStringResult()
}

type Names = ReadonlyMap<string | null, string>

function wrapVariables(declaration: VariableDeclaration, names: Names, code: MagicString) {
  const assignments: string[] = []
  for (const { id, init } of declaration.declarations) {
    if (!init) continue
    if (id.type === 'Identifier') {
      const name = names.get(id.name)
      if (!name) continue
      code.appendLeft(init.start, `__telefunc(${JSON.stringify(name)}, `)
      code.appendLeft(init.end, ')')
      continue
    }
    for (const name of getNames(id)) {
      const exported = names.get(name)
      if (exported) assignments.push(`${name} = __telefunc(${JSON.stringify(exported)}, ${name});`)
    }
  }
  if (assignments.length === 0) return
  const { start, end, kind } = declaration
  if (kind === 'const') code.overwrite(start, start + kind.length, 'let')
  code.appendLeft(end, ';' + assignments.join(''))
}

function wrapImports(declaration: ImportDeclaration, names: Names, code: MagicString, setup: string[]) {
  for (const specifier of declaration.specifiers) {
    const { name, start, end } = specifier.local
    const exported = names.get(name)
    if (!exported) continue
    const imported = `__telefunc_${name}`
    if (specifier.type === 'ImportSpecifier' && specifier.imported.start === start) {
      code.appendLeft(end, ` as ${imported}`)
    } else code.overwrite(start, end, imported)
    setup.push(`const ${name} = __telefunc(${JSON.stringify(exported)}, ${imported});`)
  }
}
