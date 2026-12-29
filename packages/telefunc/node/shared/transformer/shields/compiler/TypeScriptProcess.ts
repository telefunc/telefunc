export { TypeScriptProcess }

import { ChildProcess } from 'node:child_process'
import { API } from 'typescript/async'
import { createDeferred } from '../../../../../utils/createDeferred.js'
import { hasProp } from '../../../../../utils/hasProp.js'

/** TypeScript runs in a process of its own. On its own, `typescript/async` keeps Node from ending for as long as that
 *  process runs, and leaves a question without an answer if it crashes. */
class TypeScriptProcess {
  readonly api: API
  private child: Promise<ChildProcess | undefined> | undefined

  constructor(cwd: string) {
    this.api = new API({ cwd })
  }

  /** Runs `ask()`, which asks TypeScript. Node only waits for TypeScript meanwhile: not every build tool says when it's
   *  done. */
  async use<Result>(ask: () => Promise<Result>): Promise<Result> {
    this.child ??= this.start()
    const child = await this.child
    if (!child) return ask()
    if (hasEnded(child)) throw processEnded()
    const crashed = createDeferred<never>()
    const onExit = () => crashed.reject(processEnded())
    setNodeWaits(child, true)
    child.once('exit', onExit)
    try {
      return await Promise.race([crashed.promise, ask()])
    } finally {
      child.off('exit', onExit)
      setNodeWaits(child, false)
    }
  }

  async close(): Promise<void> {
    const child = await this.child
    // It asks TypeScript too.
    if (child) setNodeWaits(child, true)
    await this.api.close()
  }

  private async start(): Promise<ChildProcess | undefined> {
    // The first question starts it.
    await this.api.parseCommandLine([])
    const child = getChild(this.api)
    // Bun counts: after two `ref()`, one `unref()` isn't enough.
    if (child) setNodeWaits(child, false)
    return child
  }
}

/** TypeScript doesn't give its process to others: `undefined` if a later version keeps it elsewhere. */
function getChild(api: object): ChildProcess | undefined {
  if (!hasProp(api, 'client') || !hasProp(api.client, 'process')) return undefined
  const { process } = api.client
  if (process instanceof ChildProcess) return process
  return undefined
}

function hasEnded({ exitCode, signalCode }: ChildProcess): boolean {
  return exitCode !== null || signalCode !== null
}

function processEnded(): Error {
  return new Error("TypeScript's process ended, see its output")
}

function setNodeWaits(child: ChildProcess, waits: boolean): void {
  // Node also waits for its pipes.
  for (const handle of [child, child.stdin, child.stdout]) {
    if (waits && hasProp(handle, 'ref', 'function')) handle.ref()
    if (!waits && hasProp(handle, 'unref', 'function')) handle.unref()
  }
}
