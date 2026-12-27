export { isOfTemplate }

/** What TypeScript accepts for `${bigint}`. */
const BIGINT = /^-?(0|[1-9]\d*|0x[\da-f]+|0o[0-7]+|0b[01]+)$/i

/** Whether `str` is of the template literal type that has `placeholders` between `texts`: `user_${number}` is `['user_', '']` and `['number']`.
 *
 *  As in TypeScript, a placeholder ends where the text after it first occurs. */
function isOfTemplate(str: string, texts: string[], placeholders: string[]): boolean {
  const [head = '', ...separators] = texts
  const tail = separators.pop() ?? ''
  if (str.length < head.length + tail.length || !str.startsWith(head) || !str.endsWith(tail)) return false
  let rest = str.slice(head.length, str.length - tail.length)
  const values: string[] = []
  for (const separator of separators) {
    const end = rest.indexOf(separator)
    if (end === -1) return false
    values.push(rest.slice(0, end))
    rest = rest.slice(end + separator.length)
  }
  values.push(rest)
  return values.every((value, i) => isOfPlaceholder(value, placeholders[i]))
}

function isOfPlaceholder(value: string, placeholder: string | undefined): boolean {
  if (placeholder === 'number') return value !== '' && Number.isFinite(Number(value))
  if (placeholder === 'bigint') return BIGINT.test(value)
  return true
}
