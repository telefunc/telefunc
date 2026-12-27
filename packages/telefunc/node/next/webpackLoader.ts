import type { Loader, SourceMap } from '../webpack/types.js'
import { addTelefuncFiles } from './addTelefuncFiles.js'

export default async function (this: Loader, code: string, map?: SourceMap): Promise<void> {
  this.async()
  const root = JSON.stringify(this.rootContext)
  const options = '{ recursive: true, mode: "lazy", regExp: /\\.telefunc\\.[cm]?[jt]sx?$/, exclude: /node_modules/ }'
  const telefuncFiles = `((files) => Object.fromEntries(files.keys().map((key) => [key, () => files(key)])))(
  import.meta.webpackContext(${root}, ${options})
)`
  this.callback(null, await addTelefuncFiles(code, this.resource, telefuncFiles), map)
}
