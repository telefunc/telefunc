export { useProgram }
export type { App }

import fs from 'node:fs'
import path from 'node:path'
import { API } from 'typescript/async'
import { getGlobalObject } from '../../../../../utils/getGlobalObject.js'
import { getOrCreate } from '../../../../../utils/getOrCreate.js'
import { Program } from './Program.js'

type App = {
  root: string
  /** The import specifiers of the installed packages that add types */
  extensions: string[]
}

/** `canChange`: whether files can have changed since the last time */
type Asked = { telefuncFile: string; canChange: boolean }

/** Runs TypeScript for an app, in a process that ends with this one. The programs in it are kept: loading one takes
 *  most of the time. */
class Compiler {
  private readonly api: API
  private readonly programs = new Map<string | undefined, Program>()
  /** By the nearest `tsconfig.json`: the program that a file from there was found in last. Asking TypeScript for it takes
   *  long. */
  private readonly nearby = new Map<string | undefined, Program>()

  /** Settles once no file is being read. */
  private idle: Promise<unknown> = Promise.resolve()

  constructor(private readonly app: App) {
    this.api = new API({ cwd: app.root })
  }

  /** Calls `use()` with the program of `telefuncFile`, as it's on disk now. One file waits for the other, as loading
   *  the program again ends the one before. */
  use<Result>({ telefuncFile, canChange }: Asked, use: (program: Program) => Promise<Result>): Promise<Result> {
    const result = this.idle.then(async () => {
      const program = await this.findProgram(telefuncFile)
      await program.refresh(telefuncFile, canChange)
      return use(program)
    })
    this.idle = result.catch(() => {})
    return result
  }

  private async findProgram(telefuncFile: string): Promise<Program> {
    const nearest = findNearestTsConfig(path.posix.dirname(telefuncFile))
    const nearby = this.nearby.get(nearest)
    if (nearby?.includes(telefuncFile)) return nearby
    const tsconfig = await this.findTsConfig(telefuncFile)
    const program = getOrCreate(this.programs, tsconfig, () => new Program(this.api, { ...this.app, tsconfig }))
    this.nearby.set(nearest, program)
    return program
  }

  async close(): Promise<void> {
    await this.api.close()
  }

  /** As editors do: the nearest one, or one that it refers to, if it includes the file */
  private async findTsConfig(telefuncFile: string): Promise<string | undefined> {
    const snapshot = await this.api.createSnapshot({ openFiles: [telefuncFile] })
    const [opened] = snapshot.operation.openedFiles
    await snapshot.dispose()
    return opened.project.configFileName
  }
}

function findNearestTsConfig(directory: string): string | undefined {
  const tsconfig = path.posix.join(directory, 'tsconfig.json')
  if (fs.existsSync(tsconfig)) return tsconfig
  const parent = path.posix.dirname(directory)
  if (parent === directory) return undefined
  return findNearestTsConfig(parent)
}

const { compilers } = getGlobalObject('shields/compiler/Compiler.ts', {
  /** By app root: a build tool can load this file for each of its environments. */
  compilers: new Map<string, Compiler>(),
})

/** Calls `use()` with the program of a telefunc file. If TypeScript fails, the next call starts it anew. */
async function useProgram<Result>(asked: Asked, app: App, use: (program: Program) => Promise<Result>): Promise<Result> {
  const compiler = getOrCreate(compilers, app.root, () => new Compiler(app))
  try {
    return await compiler.use(asked, use)
  } catch (err) {
    compilers.delete(app.root)
    await compiler.close()
    throw err
  }
}
