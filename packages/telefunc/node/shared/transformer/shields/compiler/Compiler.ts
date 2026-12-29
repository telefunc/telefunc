export { useProgram }
export type { App }

import fs from 'node:fs'
import path from 'node:path'
import { API } from 'typescript/sync'
import { getGlobalObject } from '../../../../../utils/getGlobalObject.js'
import { getOrCreate } from '../../../../../utils/getOrCreate.js'
import { Program } from './Program.js'

type App = {
  root: string
  /** The import specifiers of the installed packages that add types */
  extensions: string[]
}

/** Runs TypeScript for an app, in a process that ends with this one. The programs in it are kept: loading one takes
 *  most of the time. */
class Compiler {
  private readonly api: API
  private readonly programs = new Map<string | undefined, Program>()
  /** By the nearest `tsconfig.json`: the program that a file from there was found in last. Asking TypeScript for it takes
   *  long. */
  private readonly nearby = new Map<string | undefined, Program>()

  constructor(private readonly app: App) {
    this.api = new API({ cwd: app.root })
  }

  /** The program of `telefuncFile`, as it's on disk now */
  getProgram(telefuncFile: string): Program {
    const program = this.findProgram(telefuncFile)
    program.refresh(telefuncFile)
    return program
  }

  private findProgram(telefuncFile: string): Program {
    const nearest = findNearestTsConfig(path.posix.dirname(telefuncFile))
    const nearby = this.nearby.get(nearest)
    if (nearby?.includes(telefuncFile)) return nearby
    const tsconfig = this.findTsConfig(telefuncFile)
    const program = getOrCreate(this.programs, tsconfig, () => new Program(this.api, { ...this.app, tsconfig }))
    this.nearby.set(nearest, program)
    return program
  }

  close(): void {
    this.api.close()
  }

  /** As editors do: the nearest one, or one that it refers to, if it includes the file */
  private findTsConfig(telefuncFile: string): string | undefined {
    const snapshot = this.api.createSnapshot({ openFiles: [telefuncFile] })
    const [opened] = snapshot.operation.openedFiles
    snapshot.dispose()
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

/** Calls `use()` with the program of `telefuncFile`. If TypeScript fails, the next call starts it anew. */
function useProgram<Result>(telefuncFile: string, app: App, use: (program: Program) => Result): Result {
  const compiler = getOrCreate(compilers, app.root, () => new Compiler(app))
  try {
    return use(compiler.getProgram(telefuncFile))
  } catch (err) {
    compilers.delete(app.root)
    compiler.close()
    throw err
  }
}
