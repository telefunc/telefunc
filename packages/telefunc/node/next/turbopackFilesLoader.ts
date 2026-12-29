import path from 'node:path'
import { javaScriptFileExtensionPattern } from '../../utils/isScriptFile.js'
import { toPosixPath } from '../../utils/path.js'
import type { FilesLoader } from '../webpack/types.js'
import { writeFilesModule } from './writeFilesModule.js'

const patterns = [`**/*.telefunc.${javaScriptFileExtensionPattern}`, '!**/node_modules/**']

export default function (this: FilesLoader): string {
  // Turbopack's root can be a parent directory, e.g. in a monorepo
  const base = toPosixPath(`./${path.relative(path.dirname(this.resource), this.rootContext)}`)
  return writeFilesModule(`const files = import.meta.glob(${JSON.stringify(patterns)}, ${JSON.stringify({ base })});`)
}
