import path from 'node:path'
import { javaScriptFileExtensionPattern } from '../../utils/isScriptFile.js'
import { toPosixPath } from '../../utils/path.js'
import type { Loader } from '../webpack/types.js'

const patterns = [`**/*.telefunc.${javaScriptFileExtensionPattern}`, '!**/node_modules/**']

/** The content of Telefunc's `getTelefuncFiles.js` with Turbopack. */
export default function (this: Loader): string {
  // Turbopack's root can be a parent directory, e.g. in a monorepo
  const base = toPosixPath(`./${path.relative(path.dirname(this.resource), this.rootContext)}`)
  return `
const files = import.meta.glob(${JSON.stringify(patterns)}, ${JSON.stringify({ base })});
const telefuncFiles = {};
for (const file of Object.keys(files)) telefuncFiles[file.slice(1)] = files[file];
export const getTelefuncFiles = () => telefuncFiles;
`
}
