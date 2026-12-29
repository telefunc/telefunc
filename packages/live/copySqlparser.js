// Copies sqlparser-ts' WASM bindings and their license into dist, where `dialects/sqlite/sqlparser.workerd.js`
// imports them.
// TODO: remove once https://github.com/guan404ming/sqlparser-ts/pull/29 is released, importing them from the package.
import { cpSync } from 'node:fs'
import { createRequire } from 'node:module'
import { pathToFileURL } from 'node:url'

const from = new URL('../wasm/', pathToFileURL(createRequire(import.meta.url).resolve('@guanmingchiu/sqlparser-ts')))
for (const file of ['sqlparser_rs_wasm.js', 'sqlparser_rs_wasm_bg.wasm', 'LICENSE'])
  cpSync(new URL(file, from), new URL(`./dist/dialects/sqlite/sqlparser/${file}`, import.meta.url))
