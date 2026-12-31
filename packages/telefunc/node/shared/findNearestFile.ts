export { findNearestFile }

import fs from 'node:fs'
import path from 'node:path'

function findNearestFile(directory: string, name: string): string | undefined {
  const file = path.posix.join(directory, name)
  if (fs.existsSync(file)) return file
  const parent = path.dirname(directory)
  if (parent === directory) return undefined
  return findNearestFile(parent, name)
}
