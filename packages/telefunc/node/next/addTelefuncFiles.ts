export { addTelefuncFiles }

// `import { Telefunc } from 'telefunc/node'` or `import { serve } from 'telefunc'`
const SERVES_TELEFUNCTIONS_RE =
  /\bfrom\s*['"]telefunc\/(?:node|bun|deno|cloudflare)['"]|\{[^{}]*\bserve\b[^{}]*\}\s*from\s*['"]telefunc['"]/

/** Adds the app's `.telefunc` files to the module that serves them, so that it finds a file no page has loaded yet.
 *  `telefuncFiles` is code that the bundler replaces with the files, by their path from the app's root. */
function addTelefuncFiles(code: string, telefuncFiles: string): string {
  if (!SERVES_TELEFUNCTIONS_RE.test(code)) return code
  // At the end, so that the source map's lines stay valid
  return [code, `import { __setTelefuncFiles } from 'telefunc';`, `__setTelefuncFiles(${telefuncFiles});`, ''].join(
    '\n',
  )
}
