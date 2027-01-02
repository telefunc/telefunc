export { parseModule }

import path from 'node:path'
import { parseSync, type ParseResult } from 'oxc-parser'

/** The syntax tree of a JavaScript or TypeScript module, and what it imports. */
function parseModule(code: string, filePath: string): ParseResult {
  // In a `.ts` file, `<T>(value: T) => value` is a function, not JSX
  let lang: 'ts' | 'tsx' = 'tsx'
  if (['.ts', '.mts', '.cts'].includes(path.extname(filePath))) lang = 'ts'
  const parsed = parseSync(filePath, code, { lang, sourceType: 'module' })
  const [error] = parsed.errors
  if (error) throw new SyntaxError(`${filePath}: ${error.message}\n${error.codeframe}`)
  return parsed
}
