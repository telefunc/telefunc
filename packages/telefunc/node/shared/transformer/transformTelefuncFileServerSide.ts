export { transformTelefuncFileServerSide, prepareTelefuncFile }

import type MagicString from 'magic-string'
import type { FileTypes } from '../../server/shield/telefunction.js'
import type { ExportDefaultDeclaration, ImportDeclaration, Program } from 'oxc-parser'
import { getExportList, getNames } from './getExportList.js'
import { isTypeScriptFile } from '../../../utils/isTypeScriptFile.js'
import { generateShields } from './shields/generateShields.js'
import { isShieldEnabled, type config } from '../../server/serverConfig.js'
import { getMagicString } from '../getMagicString.js'
import { parseModule } from '../parseModule.js'
import { toFileKey } from '../../../utils/toFileKey.js'
import { getExtensions, type Extensions } from '../extensionImports.js'

const DEFAULT_NAME = '__telefunc_default'

type ServerOptions = {
  root: string
  isDev: boolean
  prepared?: Prepared
  shield?: typeof config.shield
  extensions?: Extensions
  /** Tell the bundler which other files to watch or include in its cache key. */
  addDependencies?: (files: string[]) => void
}

type Prepared = { source: string; types?: FileTypes | false; hasCalls: boolean }

/** Vite compiles TypeScript to JavaScript between the two steps, so only this one knows where the calls are. */
async function prepareTelefuncFile(code: MagicString, id: string, options: ServerOptions): Promise<Prepared> {
  const { root, isDev, shield, extensions, addDependencies } = options
  let types: Prepared['types']
  if (!isShieldEnabled(isDev, shield)) types = false
  else if (isTypeScriptFile(id)) {
    const app = { root, extensions: (extensions ?? getExtensions(root)).server }
    types = await generateShields({ telefuncFile: id, app, addDependencies }, code)
  }
  return { source: code.original, types, hasCalls: code.hasChanged() }
}

/** Exports each telefunction with its check. */
async function transformTelefuncFileServerSide(src: string, id: string, options: ServerOptions) {
  const { root, prepared } = options
  const telefuncFilePath = toFileKey(id, root)
  const { magicString, getMagicStringResult } = getMagicString(src, id)
  const { source, types, hasCalls } = prepared ?? (await prepareTelefuncFile(magicString, id, options))
  const { body } = parseModule(src, id).program
  let exports = getExportList(src, id, body)
  // A compiler can add exports of its own to the server module.
  if (source !== src) {
    const names = new Set(getExportList(source, id).map(({ exportName }) => exportName))
    exports = exports.filter(({ exportName }) => names.has(exportName))
  }
  makeAssignable(body, new Set(exports.map(({ localName }) => localName)), magicString)
  const telefuncFile = JSON.stringify({ telefuncFilePath, appRootDir: root, types })
  magicString.append('\nimport { __decorateTelefunction } from "telefunc";')
  const init = `const __telefunc = __decorateTelefunction(${telefuncFile});`
  // A call can run at the top level, before any of the exports are decorated.
  if (hasCalls) magicString.prepend(init)
  else magicString.append(init)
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
