export { TsConfigs, readTsConfig }

import fs from 'node:fs'
import path from 'node:path'
import type { API, CompilerOptions } from 'typescript/async'
import { getOrCreate } from '../../../../../utils/getOrCreate.js'
import { toPosixPath } from '../../../../../utils/path.js'

type TsConfig = { path: string; files: ReadonlySet<string> }

/** TypeScript 7 parses `baseUrl`, but doesn't follow it. */
type Options = CompilerOptions & { baseUrl?: string }

/** The packages of `@types` whose global types an app knows, unless its tsconfig says which */
const ALL_TYPES = ['*']

const OPTIONS_WITHOUT_TSCONFIG = {
  target: 'esnext',
  module: 'esnext',
  moduleResolution: 'bundler',
  lib: ['esnext', 'dom', 'dom.iterable'],
  types: ALL_TYPES,
}

/** Tells to which tsconfig a telefunc file belongs. */
class TsConfigs {
  /** By the nearest `tsconfig.json`: those that it refers to, also by way of others, and itself as the last one */
  private readonly nearby = new Map<string, Promise<TsConfig[]>>()

  constructor(private readonly api: API) {}

  /** The nearest `tsconfig.json`, or one that it refers to, whichever includes the file. `undefined` if there is none. */
  async find(telefuncFile: string, canChange: boolean): Promise<string | undefined> {
    const nearest = findNearest(path.dirname(telefuncFile))
    if (!nearest) return undefined
    const includes = ({ files }: TsConfig) => files.has(telefuncFile)
    let tsconfigs = await getOrCreate(this.nearby, nearest, () => this.read(nearest))
    // A new file
    if (canChange && !tsconfigs.some(includes)) {
      this.nearby.delete(nearest)
      tsconfigs = await getOrCreate(this.nearby, nearest, () => this.read(nearest))
    }
    const found = tsconfigs.find(includes)
    if (found) return found.path
    // None includes it: the first one that includes anything, for its `paths`. The `tsconfig.json` of a Vite app only
    // refers to `tsconfig.app.json` and `tsconfig.node.json`.
    const own = tsconfigs.at(-1)
    if (own && own.files.size > 0) return own.path
    return (tsconfigs.find(({ files }) => files.size > 0) ?? own)?.path
  }

  private async read(nearest: string): Promise<TsConfig[]> {
    const seen = new Set<string>()
    const read = async (file: string): Promise<TsConfig[]> => {
      if (seen.has(file)) return []
      seen.add(file)
      const { fileNames, projectReferences = [] } = await this.api.parseConfigFile(file)
      const referred = await Promise.all(projectReferences.map((reference) => read(getReferredPath(reference.path))))
      return [...referred.flat(), { path: file, files: new Set<string>(fileNames) }]
    }
    return read(nearest)
  }
}

/** A reference can be a folder. */
function getReferredPath(reference: string): string {
  if (reference.endsWith('.json')) return reference
  return path.posix.join(reference, 'tsconfig.json')
}

/** The files that `tsconfig` includes, and its options. They mean what they do in TypeScript 5: most apps were made for
 *  it. */
async function readTsConfig(tsconfig: string | undefined, root: string, api: API) {
  if (!tsconfig) {
    const config = { compilerOptions: OPTIONS_WITHOUT_TSCONFIG, files: [] }
    return api.parseJsonConfigFileContent(config, { configDirectory: root })
  }
  const { fileNames, options } = await api.parseConfigFile(tsconfig)
  return { fileNames, options: modernize(options) }
}

function modernize({ baseUrl, ...options }: Options): CompilerOptions {
  const modern = { types: ALL_TYPES, ...options }
  if (baseUrl === undefined) return modern
  const paths: Record<string, string[]> = { '*': [`${baseUrl}/*`] }
  for (const [name, targets] of Object.entries(options.paths ?? {})) {
    paths[name] = targets.map((target) => toPosixPath(path.resolve(baseUrl, target)))
  }
  return { ...modern, paths }
}

function findNearest(directory: string): string | undefined {
  const tsconfig = path.posix.join(directory, 'tsconfig.json')
  if (fs.existsSync(tsconfig)) return tsconfig
  const parent = path.dirname(directory)
  if (parent === directory) return undefined
  return findNearest(parent)
}
