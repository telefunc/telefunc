export { rollupSourceMapRemove }
export { rollupSourceMapPassthrough }

// https://rollupjs.org/guide/en/#source-code-transformations

/** Remove entire source mapping, to save KBs. */
function rollupSourceMapRemove(code: string) {
  return {
    code,
    // Rollup only needs `mappings`, webpack needs the whole map
    map: { version: 3, sources: [], names: [], mappings: '' },
  }
}

/** Don't provide any source map, pass through current source map instead. */
function rollupSourceMapPassthrough(code: string): { code: string; map: null } {
  return {
    code,
    map: null,
  }
}
