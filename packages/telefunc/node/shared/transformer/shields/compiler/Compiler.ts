export { startCompiler, useProgram }
export type { App, Compiler }

import { API } from 'typescript/async'
import { createDeferred } from '../../../../../utils/createDeferred.js'
import { getOrCreate } from '../../../../../utils/getOrCreate.js'
import { closeCompiler, compilers } from './compilers.js'
import { ProgramLoader, type Program } from './Program.js'
import { TsConfigs } from './TsConfigs.js'

type App = {
  root: string
  /** The import specifiers of the installed packages that add types */
  extensions: string[]
}

/** `canChange`: whether files can have changed since the last time */
type Asked = { telefuncFile: string; canChange: boolean }

/** Runs TypeScript for an app, in a process of its own that keeps Node from ending until it's closed. The programs in it
 *  are kept: loading one takes most of the time. */
class Compiler {
  private readonly api: API
  private readonly tsconfigs: TsConfigs
  /** By their tsconfig */
  private readonly loaders = new Map<string | undefined, ProgramLoader>()
  /** TypeScript's first answer. It rejects where TypeScript can't run. */
  readonly started: Promise<unknown>
  /** Settles once no file is being read. */
  private idle: Promise<unknown>

  constructor(private readonly app: App) {
    this.api = new API({ cwd: app.root })
    this.tsconfigs = new TsConfigs(this.api)
    this.started = this.untilCrash(this.api.parseCommandLine([]))
    this.idle = this.started.catch(() => {})
  }

  /** Calls `use()` with the program of `telefuncFile`, as it's on disk now. One file waits for the other, as loading
   *  the program again ends the one before. */
  use<Result>({ telefuncFile, canChange }: Asked, use: (program: Program) => Promise<Result>): Promise<Result> {
    const read = async () => {
      const tsconfig = await this.tsconfigs.find(telefuncFile, canChange)
      const loader = getOrCreate(this.loaders, tsconfig, () => new ProgramLoader(this.api, { ...this.app, tsconfig }))
      const program = await loader.refresh(telefuncFile, canChange)
      return use(program)
    }
    const result = this.idle.then(() => this.untilCrash(read()))
    this.idle = result.catch(() => {})
    return result
  }

  /** If TypeScript crashes, it never answers the open questions. A new one fails. */
  private async untilCrash<Result>(answer: Promise<Result>): Promise<Result> {
    const { promise: crashed, reject } = createDeferred<never>()
    const timer = setInterval(() => this.api.parseCommandLine([]).catch(reject), 1_000)
    try {
      return await Promise.race([answer, crashed])
    } finally {
      clearInterval(timer)
    }
  }

  async close(): Promise<void> {
    await this.idle
    // It rejects once TypeScript has crashed.
    await this.untilCrash(this.api.close()).catch(() => {})
  }
}

/** It rejects where TypeScript can't run. */
async function startCompiler(app: App): Promise<void> {
  await getCompiler(app).started
}

/** Calls `use()` with the program of a telefunc file. If TypeScript fails, the next call starts it anew. */
async function useProgram<Result>(asked: Asked, app: App, use: (program: Program) => Promise<Result>): Promise<Result> {
  const compiler = getCompiler(app)
  try {
    return await compiler.use(asked, use)
  } catch (cause) {
    // Not one that was started since
    if (compilers.get(app.root) === compiler) await closeCompiler(app.root)
    throw new Error(`TypeScript failed to read ${asked.telefuncFile}`, { cause })
  }
}

function getCompiler(app: App): Compiler {
  return getOrCreate(compilers, app.root, () => new Compiler(app))
}
