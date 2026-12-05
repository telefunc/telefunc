export { toFileKey }

import { assertUsage } from './assert.js'
import { toPosixPath } from './path.js'
import pc from '@brillout/picocolors'

/** The path of a `.telefunc.js` file relative to the root directory, as the client sends it: `/pages/todo.telefunc.ts`. */
function toFileKey(filePathAbsolute: string, rootDir: string): string {
  const filePath = toPosixPath(filePathAbsolute)
  const root = toPosixPath(rootDir).replace(/\/+$/, '')
  assertUsage(
    filePath.startsWith(`${root}/`),
    `The telefunc file ${filePath} needs to live inside the root directory ${root || '/'}: move it there, or change ${pc.cyan('config.root')}, see https://telefunc.com/root`,
  )
  return filePath.slice(root.length)
}
