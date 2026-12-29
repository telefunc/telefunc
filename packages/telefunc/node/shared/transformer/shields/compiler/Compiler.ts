export { useProgram }
export type { App }

import { API } from 'typescript/async'
import { getGlobalObject } from '../../../../../utils/getGlobalObject.js'
import { getOrCreate } from '../../../../../utils/getOrCreate.js'
import { Program } from './Program.js'
import { TsConfigs } from './TsConfigs.js'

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
  private readonly tsconfigs: TsConfigs
  /** By their tsconfig */
  private readonly programs = new Map<string | undefined, Program>()
  /** Settles once no file is being read. */
  private idle: Promise<unknown> = Promise.resolve()

  constructor(private readonly app: App) {
    this.api = new API({ cwd: app.root })
    this.tsconfigs = new TsConfigs(this.api)
  }

  /** Calls `use()` with the program of `telefuncFile`, as it's on disk now. One file waits for the other, as loading
   *  the program again ends the one before. */
  use<Result>({ telefuncFile, canChange }: Asked, use: (program: Program) => Promise<Result>): Promise<Result> {
    const result = this.idle.then(async () => {
      const tsconfig = await this.tsconfigs.find(telefuncFile, canChange)
      const program = getOrCreate(this.programs, tsconfig, () => new Program(this.api, { ...this.app, tsconfig }))
      await program.refresh(telefuncFile, canChange)
      return use(program)
    })
    this.idle = result.catch(() => {})
    return result
  }

  async close(): Promise<void> {
    await this.api.close()
  }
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
