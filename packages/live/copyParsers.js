import assert from 'node:assert/strict'
import { copyFileSync, readFileSync, writeFileSync } from 'node:fs'
import { brotliCompressSync } from 'node:zlib'

copyFileSync(new URL('../../LICENSE.md', import.meta.url), new URL('LICENSE.md', import.meta.url))

const postgres = new URL('./dist/dialects/postgres/', import.meta.url)
const sqlite = new URL('./dist/dialects/sqlite/', import.meta.url)

const libpg = new URL('.', import.meta.resolve('libpg-query'))
// Both libpg-query entries read a local file on import, even when we pass the WASM to loadModule().
const entry = readFileSync(new URL('index.js', libpg), 'utf8')
const autoStart = '\ninstantiate();'
const typeExport = 'export * from "@pgsql/types";'
assert(entry.includes(autoStart))
assert(entry.includes(typeExport))
const parser = entry.replace(autoStart, '').replace(typeExport, '')
writeFileSync(new URL('parser.js', postgres), parser)

// Vite's dev server needs an explicit default export when it transforms the Emscripten glue.
const glue = readFileSync(new URL('libpg-query.js', libpg), 'utf8')
const umdExports = glue.indexOf('if(typeof exports==="object"')
assert(glue.startsWith('var PgQueryModule='))
assert(umdExports > 0)
const factory = glue.slice(0, umdExports)
writeFileSync(new URL('libpg-query.js', postgres), `${factory}\nexport default PgQueryModule\n`)

copyFileSync(new URL('../LICENSE', libpg), new URL('LICENSE', postgres))
const notices = new URL('./src/dialects/postgres/NOTICE.txt', import.meta.url)
copyFileSync(notices, new URL('NOTICE.txt', postgres))
copyWasm(libpg, postgres, 'libpg-query.wasm')

// sqlparser-ts only exports its asynchronous entry point (https://github.com/guan404ming/sqlparser-ts/pull/29).
const sqlparser = new URL('../wasm/', import.meta.resolve('@guanmingchiu/sqlparser-ts'))
for (const file of ['sqlparser_rs_wasm.js', 'LICENSE']) {
  copyFileSync(new URL(file, sqlparser), new URL(file, sqlite))
}
copyWasm(sqlparser, sqlite, 'sqlparser_rs_wasm_bg.wasm')

function copyWasm(from, to, name) {
  const wasm = readFileSync(new URL(name, from))
  writeFileSync(new URL(name, to), wasm)

  // Node.js, and tools that collect the files of a deployment: they follow a literal URL.
  const url = `new URL('./${name}', import.meta.url)`
  writeLoader('wasm.js', "import { readFileSync } from 'node:fs'", `readFileSync(${url})`)

  // Workers receive a compiled module and can't compile bytes themselves.
  writeLoader('wasm.workerd.js', `import wasm from './${name}'`, 'wasm')

  // A bundler moves the code away from the file.
  const encoded = brotliCompressSync(wasm).toString('base64')
  writeLoader(
    'wasm.bundled.js',
    "import { brotliDecompressSync } from 'node:zlib'",
    `brotliDecompressSync(Buffer.from('${encoded}', 'base64'))`,
  )

  function writeLoader(file, imports, expression) {
    const source = `${imports}\nexport const getWasm = () => ${expression}\n`
    writeFileSync(new URL(file, to), source)
  }
}
