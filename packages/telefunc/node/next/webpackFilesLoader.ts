import { NODE_MODULES_RE, TELEFUNC_SCRIPT_RE } from '../shared/fileSelectors.js'
import type { FilesLoader } from '../webpack/types.js'
import { writeFilesModule } from './writeFilesModule.js'

export default function (this: FilesLoader): string {
  // webpack reads the options without running the code, so each must be a literal
  return writeFilesModule(`
const loadFile = import.meta.webpackContext(${JSON.stringify(this.rootContext)}, {
  recursive: true,
  mode: 'lazy',
  regExp: ${TELEFUNC_SCRIPT_RE},
  exclude: ${NODE_MODULES_RE},
});
const files = Object.fromEntries(loadFile.keys().map((file) => [file, () => loadFile(file)]));`)
}
