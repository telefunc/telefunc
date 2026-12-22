export { linesOf }

type Token = { text: string; className: string | undefined }

const TOKENS =
  /(\/\/.*|\/\*[\s\S]*?\*\/)|('(?:\\.|[^'\\])*'|"(?:\\.|[^"\\])*"|`(?:\\.|[^`\\])*`)|\b(export|import|from|const|let|type|class|extends|function|async|await|return|if|else|throw|try|catch|new|of|typeof|as|void)\b|\b(\d[\d_]*)\b|([A-Za-z_$][\w$]*)(?=\()/g
const TOKEN_CLASSES = ['comment', 'string', 'keyword', 'number', 'call']
const LEADING_INDENT = /^ */

/** Splits source code into lines, each with its leading indentation and highlighted tokens. */
function linesOf(code: string): { indent: number; tokens: Token[] }[] {
  const tokens: Token[] = []
  let last = 0
  for (const match of code.matchAll(TOKENS)) {
    tokens.push({ text: code.slice(last, match.index), className: undefined })
    const group = match.slice(1).findIndex((value) => value !== undefined)
    tokens.push({ text: match[0], className: `token-${TOKEN_CLASSES[group]}` })
    last = match.index + match[0].length
  }
  tokens.push({ text: code.slice(last), className: undefined })
  const lines: Token[][] = [[]]
  let currentLine = lines[0]
  for (const { text, className } of tokens) {
    text.split('\n').forEach((piece, i) => {
      if (i > 0) {
        currentLine = []
        lines.push(currentLine)
      }
      if (piece) currentLine.push({ text: piece, className })
    })
  }
  return lines.map((line) => {
    const first = line[0]
    if (!first) return { indent: 0, tokens: line }
    const indent = LEADING_INDENT.exec(first.text)?.[0].length ?? 0
    if (indent) line[0] = { ...first, text: first.text.slice(indent) }
    return { indent, tokens: line }
  })
}
