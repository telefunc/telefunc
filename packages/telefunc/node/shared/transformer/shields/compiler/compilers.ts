export { compilers, closeCompiler }

import { getGlobalObject } from '../../../../../utils/getGlobalObject.js'
import type { Compiler } from './Compiler.js'

const { compilers } = getGlobalObject('shields/compiler/compilers.ts', {
  /** By app root: a build tool can load this file for each of its environments. */
  compilers: new Map<string, Compiler>(),
})

/** Ends TypeScript's process for the app at `root`. The next telefunc file starts it anew, and reads all files again. */
async function closeCompiler(root: string): Promise<void> {
  const compiler = compilers.get(root)
  compilers.delete(root)
  await compiler?.close()
}
