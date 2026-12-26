export { getExportList }
export type { ExportList }

import { init, parse, type Export, type DirectExport, type Import } from 'es-module-lexer'
import { assertUsage } from '../../../utils/assert.js'

type ExportList = { exportName: string; localName: string | null }[]

async function getExportList(src: string, filePath: string): Promise<ExportList> {
  await init()
  const [imports, exports] = parse(src)
  const exportList: ExportList = []
  for (const e of exports) {
    if (e.typeOnly) continue
    assertNoReExport(e, src, imports, filePath)
    exportList.push({ exportName: e.name, localName: e.localName ?? null })
  }
  return exportList
}

// `export { onFoo } from './impl.js'` creates no local binding the generated code (telefunction
// decoration, shield()) could reference — the telefunction would crash at runtime instead of getting
// registered. Not worth supporting (https://github.com/telefunc/telefunc/issues/462) => usage error.
// Type-only re-exports (`export type { T } from './impl.js'`) are fine.
function assertNoReExport(
  e: Export,
  src: string,
  imports: readonly Import[],
  filePath: string,
): asserts e is DirectExport {
  if (e.type === 'direct') return
  const statement = src.slice(e.exportStart, imports[e.importIndex]?.importEnd)
  assertUsage(
    false,
    `The telefunc file ${filePath} contains \`${statement}\` which isn't supported — define telefunctions in the .telefunc file itself instead of re-exporting them. If you have a use case for re-exports, comment at https://github.com/telefunc/telefunc/issues/462`,
  )
}
