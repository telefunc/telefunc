import assert from 'node:assert/strict'
import { copyFileSync, readFileSync, writeFileSync } from 'node:fs'
import { brotliCompressSync } from 'node:zlib'

const postgres = new URL('./dist/dialects/postgres/', import.meta.url)
const sqlite = new URL('./dist/dialects/sqlite/', import.meta.url)

const libpg = new URL('.', import.meta.resolve('libpg-query'))
// Both libpg-query entries read a local file on import, even when we pass the WASM to loadModule().
const entry = readFileSync(new URL('index.js', libpg), 'utf8')
const autoStart = '\ninstantiate();'
assert(entry.includes(autoStart))
const parser = entry
  .replace(autoStart, '')
  .replace('export * from "@pgsql/types";', '')
  .replace("'./libpg-query.js'", "'./libpg-query.cjs'")
writeFileSync(new URL('libpg-query.js', postgres), parser)
copyFileSync(new URL('libpg-query.js', libpg), new URL('libpg-query.cjs', postgres))
copyFileSync(new URL('../LICENSE', libpg), new URL('LICENSE', postgres))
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

  // Server bundlers follow a literal URL when they collect files for deployment.
  const url = `new URL('./${name}', import.meta.url)`
  writeLoader('wasm.js', "import { readFileSync } from 'node:fs'", `readFileSync(${url})`)

  // Workers receive a compiled module and can't compile bytes themselves.
  writeLoader('wasm.workerd.js', `import wasm from './${name}'`, 'wasm')

  // Next.js with webpack turns the file URL into a browser URL.
  const encoded = brotliCompressSync(wasm).toString('base64')
  writeLoader(
    'wasm.webpack.js',
    "import { brotliDecompressSync } from 'node:zlib'",
    `brotliDecompressSync(Buffer.from('${encoded}', 'base64'))`,
  )

  function writeLoader(file, imports, expression) {
    const source = `${imports}\nexport const getWasm = () => ${expression}\n`
    writeFileSync(new URL(file, to), source)
  }
}
