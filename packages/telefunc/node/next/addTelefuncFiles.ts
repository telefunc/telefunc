export { addTelefuncFiles }

import { parseModule } from '../shared/parseModule.js'

/** Adds the app's `.telefunc` files to the module that serves them, so that it finds a file no page has loaded yet:
 *  Next.js builds each route on its own. `telefuncFiles` is code that the bundler replaces with the files, by their path
 *  from the app's root. */
async function addTelefuncFiles(code: string, id: string, telefuncFiles: string): Promise<string> {
  if (!(await servesTelefunctions(code, id))) return code
  // At the end, so that the source map's lines stay valid
  return [code, `import { __setTelefuncFiles } from 'telefunc';`, `__setTelefuncFiles(${telefuncFiles});`, ''].join(
    '\n',
  )
}

const SERVERS = ['telefunc/node', 'telefunc/bun', 'telefunc/deno', 'telefunc/cloudflare']
const SERVE_IMPORT_RE = /\bserve\b|\*\s*as\b/

/** Whether the module imports `Telefunc` (`telefunc/node`, ...) or `serve` (`telefunc`). */
async function servesTelefunctions(code: string, id: string): Promise<boolean> {
  if (!code.includes('telefunc')) return false
  const module = await parseModule(code, id)
  return module.imports.some((imported) => {
    if (imported.n === undefined) return false
    if (SERVERS.includes(imported.n)) return true
    if (imported.n !== 'telefunc') return false
    const isDynamic = imported.d > -1
    const statement = module.code.slice(imported.ss, imported.se)
    return isDynamic || SERVE_IMPORT_RE.test(statement)
  })
}
