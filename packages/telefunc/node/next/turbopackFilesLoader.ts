import path from 'node:path'
import { javaScriptFileExtensionPattern } from '../../utils/isScriptFile.js'
import { toPosixPath } from '../../utils/path.js'
import type { Loader } from '../webpack/types.js'

const patterns = [`**/*.telefunc.${javaScriptFileExtensionPattern}`, '!**/node_modules/**']

/** The content of Telefunc's `loadTelefuncFilesUsingBundler.js` with Turbopack. */
export default function (this: Loader): string {
  // Turbopack's root can be a parent directory, e.g. in a monorepo
  const base = toPosixPath(`./${path.relative(path.dirname(this.resource), this.rootContext)}`)
  return `
import { loadTelefuncFilesUsingNext } from './loadTelefuncFilesUsingNext.js';
const files = import.meta.glob(${JSON.stringify(patterns)}, ${JSON.stringify({ base })});
export const loadTelefuncFilesUsingBundler = () => loadTelefuncFilesUsingNext(files);
export const assertBuild = () => {};
`
}
