export { filesModule, writeFilesModule }

/** Where the module is in Telefunc's package. */
const filesModule = 'dist/node/server/runTelefunc/loadTelefuncFilesUsingBundler.js'

/** The module's content. `filesCode` declares `files`, as its bundler finds them. */
function writeFilesModule(filesCode: string): string {
  return `
import { getNextCatalog } from './getNextCatalog.js';
${filesCode}
const catalog = getNextCatalog(files);
export const loadTelefuncFilesUsingBundler = () => catalog;
export const assertBuild = () => {};
`
}
