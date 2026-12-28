import { NODE_MODULES_RE, TELEFUNC_SCRIPT_RE } from '../webpack/install.js'
import type { Loader } from '../webpack/types.js'

/** The content of Telefunc's `getTelefuncFiles.js` with webpack. */
export default function (this: Loader): string {
  // webpack reads the options without running the code, so each must be a literal
  return `
const loadFile = import.meta.webpackContext(${JSON.stringify(this.rootContext)}, {
  recursive: true,
  mode: 'lazy',
  regExp: ${TELEFUNC_SCRIPT_RE},
  exclude: ${NODE_MODULES_RE},
});
const telefuncFiles = {};
for (const file of loadFile.keys()) telefuncFiles[file.slice(1)] = () => loadFile(file);
export const getTelefuncFiles = () => telefuncFiles;
`
}
