import { NODE_MODULES_RE, TELEFUNC_SCRIPT_RE } from '../webpack/install.js'
import type { Loader } from '../webpack/types.js'

/** The content of Telefunc's `loadTelefuncFilesUsingBundler.js` with webpack. */
export default function (this: Loader): string {
  // webpack reads the options without running the code, so each must be a literal
  return `
import { loadTelefuncFilesUsingNext } from './loadTelefuncFilesUsingNext.js';
const loadFile = import.meta.webpackContext(${JSON.stringify(this.rootContext)}, {
  recursive: true,
  mode: 'lazy',
  regExp: ${TELEFUNC_SCRIPT_RE},
  exclude: ${NODE_MODULES_RE},
});
const files = Object.fromEntries(loadFile.keys().map((file) => [file, () => loadFile(file)]));
export const loadTelefuncFilesUsingBundler = () => loadTelefuncFilesUsingNext(files);
export const assertBuild = () => {};
`
}
