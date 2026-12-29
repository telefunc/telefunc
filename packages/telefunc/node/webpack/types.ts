export type { Loader }
export type { Compiler }
export type { SourceMap }

// Subset of `import type { LoaderDefinitionFunction } from 'webpack'`
type Loader = {
  _compiler: Compiler
  resource: string
  mode: 'production' | 'development'
  // https://webpack.js.org/api/loaders/#thisasync
  async: () => Callback
  // https://webpack.js.org/api/loaders/#thisadddependency
  addDependency: (file: string) => void
}

// https://webpack.js.org/api/loaders/#thiscallback
type Callback = (err: Error | null, content?: string | Buffer, sourceMap?: SourceMap, meta?: any) => void

// Subset of:
// ```ts
// declare interface SourceMap {
// 	version: number;
// 	sources: string[];
// 	mappings: string;
// 	file?: string;
// 	sourceRoot?: string;
// 	sourcesContent?: string[];
// 	names?: string[];
// 	debugId?: string;
// }
// ```
// https://github.com/webpack/webpack/blob/79c5575cfc85f5edd76a5b07c52311d87d1d77a5/types.d.ts#L14365-L14374
type SourceMap = {
  mappings: string
}

type Compiler = {
  name: string
  context: string
  // Since webpack 5: https://webpack.js.org/api/compiler-hooks/#shutdown
  hooks: { shutdown?: { tapPromise: (name: string, callback: () => Promise<void>) => void } }
}
