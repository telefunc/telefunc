export { isTypeScriptFile }

import path from 'node:path'

const EXTENSIONS = ['.ts', '.tsx', '.mts', '.cts']

function isTypeScriptFile(filePath: string): boolean {
  return EXTENSIONS.includes(path.extname(filePath))
}
