export { transformTelefuncFileServerSide }

import type MagicString from 'magic-string'
import type { ExportDefaultDeclaration, ImportDeclaration, Program } from 'oxc-parser'
import { getExportList, getNames } from './getExportList.js'
import { isTypeScriptFile } from '../../../utils/isTypeScriptFile.js'
import { generateShields } from './shields/generateShields.js'
import { isShieldEnabled } from '../../server/serverConfig.js'
import { getMagicString } from '../getMagicString.js'
import { parseModule } from '../parseModule.js'
import { toFileKey } from '../../../utils/toFileKey.js'
import { getExtensions } from '../extensionImports.js'

const DEFAULT_NAME = '__telefunc_default'

/** Exports each telefunction with its check. When the host tracks dependencies, tell it which files contributed types. */
async function transformTelefuncFileServerSide(
  src: string,
  id: string,
  appRootDir: string,
  isDev: boolean,
  addDependencies?: (files: string[]) => void,
) {
  const telefuncFilePath = toFileKey(id, appRootDir)
  let types
  if (!isShieldEnabled(isDev)) types = false
  else if (isTypeScriptFile(id)) {
    const app = { root: appRootDir, extensions: getExtensions(appRootDir).server }
    types = await generateShields({ telefuncFile: id, app, addDependencies })
  }

  const { body } = parseModule(src, id).program
  const exports = getExportList(src, id, body)
  const { magicString, getMagicStringResult } = getMagicString(src, id)
  makeAssignable(body, new Set(exports.map(({ localName }) => localName)), magicString)
  // At the end, it moves no line of the app. The app's calls run after it, those within the file too.
  const telefuncFile = JSON.stringify({ telefuncFilePath, appRootDir, types })
  magicString.append('\nimport { __decorateTelefunction } from "telefunc";')
  magicString.append(`const __telefunc = __decorateTelefunction(${telefuncFile});`)
  for (const { exportName, localName } of exports) {
    const name = localName ?? DEFAULT_NAME
    magicString.append(`${name} = __telefunc(${JSON.stringify(exportName)}, ${name});`)
  }
  return getMagicStringResult()
}

type Names = ReadonlySet<string | null>

/** Turns every exported name into one that can be assigned: `export const onSave` into `export let onSave`. */
function makeAssignable(body: Program['body'], names: Names, code: MagicString): void {
  for (const statement of body) {
    if (statement.type === 'ImportDeclaration') declareImports(statement, names, code)
    if (statement.type === 'ExportDefaultDeclaration') declareDefault(statement, names, code)
    let declaration = null
    if (statement.type === 'VariableDeclaration') declaration = statement
    if (statement.type === 'ExportNamedDeclaration') declaration = statement.declaration
    if (declaration?.type !== 'VariableDeclaration' || declaration.kind !== 'const') continue
    const declared = declaration.declarations.flatMap(({ id }) => getNames(id))
    if (!declared.some((name) => names.has(name))) continue
    code.overwrite(declaration.start, declaration.start + 'const'.length, 'let')
  }
}

function declareImports({ specifiers, end }: ImportDeclaration, names: Names, code: MagicString): void {
  for (const specifier of specifiers) {
    const { local } = specifier
    if (!names.has(local.name)) continue
    const imported = `__telefunc_${local.name}`
    if (specifier.type === 'ImportSpecifier' && specifier.imported.start === local.start) {
      code.appendLeft(local.end, ` as ${imported}`)
    } else {
      code.overwrite(local.start, local.end, imported)
    }
    code.appendLeft(end, `;let ${local.name} = ${imported};`)
  }
}

function declareDefault({ declaration, start, end }: ExportDefaultDeclaration, names: Names, code: MagicString): void {
  if (declaration.type === 'Identifier') {
    code.overwrite(start, end, `export { ${declaration.name} as default };`)
  } else if (names.has(null)) {
    code.overwrite(start, declaration.start, `let ${DEFAULT_NAME} = `)
    code.append(`\nexport { ${DEFAULT_NAME} as default };`)
  }
}
