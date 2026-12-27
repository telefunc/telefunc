export { parseModule }

import { init, parse } from 'es-module-lexer'

/** The imports and exports of `code`, and the code they index: `code`, compiled if es-module-lexer can't read it. */
async function parseModule(code: string, filePath: string) {
  await init
  try {
    const [imports, exports] = parse(code)
    return { code, imports, exports }
  } catch {
    // es-module-lexer can't read most JSX
    const compiled = await compileJsx(code, filePath)
    const [imports, exports] = parse(compiled)
    return { code: compiled, imports, exports }
  }
}

async function compileJsx(code: string, filePath: string): Promise<string> {
  const { ts } = await import('ts-morph')
  const compilerOptions = {
    target: ts.ScriptTarget.ESNext,
    module: ts.ModuleKind.ESNext,
    jsx: ts.JsxEmit.React,
    // Keeps the imports that nothing uses
    verbatimModuleSyntax: true,
  }
  return ts.transpileModule(code, { fileName: filePath, compilerOptions }).outputText
}
