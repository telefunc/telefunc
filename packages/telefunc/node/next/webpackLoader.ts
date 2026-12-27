import { runLoader } from '../webpack/runLoader.js'
import type { Loader, SourceMap } from '../webpack/types.js'
import { addTelefuncFiles } from './addTelefuncFiles.js'

export default function (this: Loader, input: string, inputMap?: SourceMap): void {
  void runLoader(this, () => load(this, input, inputMap))
}

async function load(loader: Loader, input: string, map: SourceMap | undefined) {
  // webpack reads these options as it parses the code: they must be literals
  const telefuncFiles = `(() => {
  const loadFile = import.meta.webpackContext(${JSON.stringify(loader.rootContext)}, {
    recursive: true,
    mode: 'lazy',
    regExp: /\\.telefunc\\.[cm]?[jt]sx?$/,
    exclude: /node_modules/,
  });
  const files = {};
  for (const file of loadFile.keys()) files[file] = () => loadFile(file);
  return files;
})()`
  const code = await addTelefuncFiles(input, loader.resource, telefuncFiles)
  return { code, map }
}
