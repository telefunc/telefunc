export { useProgram, closeCompiler }
export type { App }

import { getGlobalObject } from '../../../../../utils/getGlobalObject.js'
import { getOrCreate } from '../../../../../utils/getOrCreate.js'
import { Program } from './Program.js'
import { TsConfigs } from './TsConfigs.js'
import { TypeScriptProcess } from './TypeScriptProcess.js'

type App = {
  root: string
  /** The import specifiers of the installed packages that add types */
  extensions: string[]
}

/** `canChange`: whether files can have changed since the last time */
type Asked = { telefuncFile: string; canChange: boolean }

/** Runs TypeScript for an app, in a process that ends with this one, or once it's closed. The programs in it are kept:
 *  loading one takes most of the time. */
class Compiler {
  private readonly typescript: TypeScriptProcess
  private readonly tsconfigs: TsConfigs
  /** By their tsconfig */
  private readonly programs = new Map<string | undefined, Program>()
  /** Settles once no file is being read. */
  private idle: Promise<unknown> = Promise.resolve()

  constructor(private readonly app: App) {
    this.typescript = new TypeScriptProcess(app.root)
    this.tsconfigs = new TsConfigs(this.typescript.api)
  }

  /** Calls `use()` with the program of `telefuncFile`, as it's on disk now. One file waits for the other, as loading
   *  the program again ends the one before. */
  use<Result>({ telefuncFile, canChange }: Asked, use: (program: Program) => Promise<Result>): Promise<Result> {
    const { api } = this.typescript
    const read = async () => {
      const tsconfig = await this.tsconfigs.find(telefuncFile, canChange)
      const program = getOrCreate(this.programs, tsconfig, () => new Program(api, { ...this.app, tsconfig }))
      await program.refresh(telefuncFile, canChange)
      return use(program)
    }
    const result = this.idle.then(() => this.typescript.use(read))
    this.idle = result.catch(() => {})
    return result
  }

  async close(): Promise<void> {
    await this.idle
    await this.typescript.close()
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
    // Not one that was started since
    if (compilers.get(app.root) === compiler) await closeCompiler(app.root)
    throw err
  }
}

/** Ends TypeScript's process for the app at `root`. The next telefunc file starts it anew, and reads all files again. */
async function closeCompiler(root: string): Promise<void> {
  const compiler = compilers.get(root)
  compilers.delete(root)
  await compiler?.close()
}
