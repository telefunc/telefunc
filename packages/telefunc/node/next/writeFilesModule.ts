export { writeFilesModule }

/** The content of Telefunc's `loadTelefuncFilesUsingBundler.js`. `filesCode` declares `files`, as its bundler finds them. */
function writeFilesModule(filesCode: string): string {
  return `
import { getNextCatalog } from './getNextCatalog.js';
${filesCode}
const catalog = getNextCatalog(files);
export const loadTelefuncFilesUsingBundler = () => catalog;
export const assertBuild = () => {};
`
}
