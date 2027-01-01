export type { Loader, FilesLoader, Compiler, SourceMap }

import type { config } from '../server/serverConfig.js'

// Subset of webpack's LoaderContext, also provided by Turbopack
type FilesLoader = {
  resource: string
  rootContext: string
}

type Loader = (Webpack | Turbopack) & {
  resource: string
  mode: 'production' | 'development'
  getOptions: () => { isServerSide?: boolean; shield?: typeof config.shield }
  async: () => (err: Error | null, content?: string, sourceMap?: SourceMap) => void
  addDependency: (file: string) => void
  getResolve: (options: { dependencyType: 'esm' }) => (directory: string, request: string) => Promise<string>
}

type SourceMap = { mappings: string }

type Webpack = {
  _compiler: { name: string; context: string }
}

type Turbopack = {
  rootContext: string
}

type Compiler = {
  context: string
  hooks: { shutdown: { tapPromise: (name: string, callback: () => Promise<void>) => void } }
}
