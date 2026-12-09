export { toFileKey }

import { assert, assertUsage } from './assert.js'
import { isTelefuncFilePath } from './isTelefuncFilePath.js'
import { assertPosixPath } from './path.js'
import pc from '@brillout/picocolors'

const TRAILING_SLASHES_RE = /\/+$/

/** The path of a `.telefunc.js` file relative to the root directory, as the client sends it: `/pages/todo.telefunc.ts`. */
function toFileKey(filePathAbsolute: string, rootDir: string): string {
  assertPosixPath(filePathAbsolute)
  assertPosixPath(rootDir)
  assert(isTelefuncFilePath(filePathAbsolute))
  const root = rootDir.replace(TRAILING_SLASHES_RE, '')
  assertUsage(
    filePathAbsolute.startsWith(`${root}/`),
    `The telefunc file ${filePathAbsolute} needs to live inside the root directory ${root || '/'}: move it there, or change ${pc.cyan('config.root')}, see https://telefunc.com/root`,
  )
  const relativePath = filePathAbsolute.slice(root.length + 1)
  assertPosixPath(relativePath)
  assert(!relativePath.startsWith('/') && !relativePath.startsWith('.'))
  const fileKey = `/${relativePath}`
  assert(isTelefuncFilePath(fileKey))
  return fileKey
}
