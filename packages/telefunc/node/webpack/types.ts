export type { Loader }
export type { WebpackLoader }
export type { Compiler }

import type { SourceMap } from '../shared/transformer/transformModule.js'

// Subset of `import type { LoaderDefinitionFunction } from 'webpack'`, which Turbopack provides too
type Loader = {
  resource: string
  rootContext: string
  getOptions: () => unknown
  addDependency: (file: string) => void
  mode: 'production' | 'development'
  // https://webpack.js.org/api/loaders/#thiscallback
  callback: (err: Error | null, content?: string | Buffer, sourceMap?: SourceMap, meta?: any) => void
}
type WebpackLoader = Loader & { _compiler: Compiler }

type Compiler = {
  name: string
  context: string
  hooks: any
}
