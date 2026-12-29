export type { Loader, FilesLoader, Compiler }

import type { config } from '../server/serverConfig.js'
import type { SourceMap } from '../shared/transformer/transformModule.js'

// Subset of webpack's LoaderContext, also provided by Turbopack
type FilesLoader = {
  resource: string
  rootContext: string
}

type Loader = (Webpack | Turbopack) & {
  resource: string
  mode: 'production' | 'development'
  // Webpack 4 (Nuxt 2) has no getOptions().
  getOptions?: () => { isServerSide?: boolean; shield?: typeof config.shield }
  async: () => (err: Error | null, content?: string, sourceMap?: SourceMap) => void
  addDependency: (file: string) => void
}

type Webpack = {
  _compiler: { name: string; context: string }
}

type Turbopack = {
  rootContext: string
}

type Compiler = {
  context: string
  // Since webpack 5: https://webpack.js.org/api/compiler-hooks/#shutdown
  hooks: { shutdown?: { tapPromise: (name: string, callback: () => Promise<void>) => void } }
}
