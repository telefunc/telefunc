import { runLoader } from '../webpack/runLoader.js'
import type { Loader, SourceMap } from '../webpack/types.js'
import { addTelefuncFiles } from './addTelefuncFiles.js'

export default function (this: Loader, code: string, map?: SourceMap): void {
  const root = JSON.stringify(this.rootContext)
  const options = '{ recursive: true, mode: "lazy", regExp: /\\.telefunc\\.[cm]?[jt]sx?$/, exclude: /node_modules/ }'
  const telefuncFiles = `((files) => Object.fromEntries(files.keys().map((key) => [key, () => files(key)])))(
  import.meta.webpackContext(${root}, ${options})
)`
  runLoader(this, async () => ({ code: await addTelefuncFiles(code, this.resource, telefuncFiles), map }))
}
