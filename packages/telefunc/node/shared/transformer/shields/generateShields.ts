export { generateShields }

import type MagicString from 'magic-string'
import { assertWarning } from '../../../../utils/assert.js'
import type { App } from './compiler/Compiler.js'
import type { TelefuncFile } from './compiler/readTypes.js'
import { makeTable } from './makeTable.js'

async function generateShields(file: TelefuncFile, code?: MagicString) {
  const typescript = await startTypeScript(file.app)
  if (!typescript) return undefined
  const types = await typescript.readTypes(file, code?.original)
  const { entries, telefunctions, calls } = makeTable(types)
  for (const { method, start, end, ref, name, optionalDot } of calls) {
    code?.appendRight(start, `__telefunc.${method}(${ref}, ${JSON.stringify(name)}, `)
    code?.appendLeft(end, ')')
    if (optionalDot !== undefined) code?.appendLeft(optionalDot, '?')
  }
  return { json: JSON.stringify(entries), refs: Object.fromEntries(telefunctions) }
}

/** `undefined` where TypeScript can't run: the server then refuses the arguments that `shield()` doesn't define. */
async function startTypeScript(app: App) {
  try {
    const typescript = await import('./compiler/readTypes.js')
    await typescript.startCompiler(app)
    return typescript
  } catch (err) {
    assertWarning(
      false,
      `TypeScript can't run here, so Telefunc can't read the types of telefunctions: define their arguments with shield(), see https://telefunc.com/shield (${err})`,
      { onlyOnce: true },
    )
    return undefined
  }
}
