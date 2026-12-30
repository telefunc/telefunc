// sqlparser-ts' WASM bindings, which the build copies here (`copyParsers.js`).
export function initSync(module: { module: WebAssembly.Module | Uint8Array }): unknown
export function parse_sql(dialect: string, sql: string): any
