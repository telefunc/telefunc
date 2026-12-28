export { parseModule }

import path from 'node:path'
import { ts } from 'ts-morph'

/** The syntax tree of a JavaScript or TypeScript module. */
function parseModule(code: string, filePath: string): ts.SourceFile {
  // In a `.ts` file, `<T>(value: T) => value` is a function, not JSX
  let kind = ts.ScriptKind.TSX
  if (['.ts', '.mts', '.cts'].includes(path.extname(filePath))) kind = ts.ScriptKind.TS
  return ts.createSourceFile(filePath, code, ts.ScriptTarget.Latest, false, kind)
}
