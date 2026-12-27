export { isOfTemplate }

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
  return values.every((value, i) => placeholders[i] !== 'number' || isNumber(value))
}

function isNumber(str: string): boolean {
  return str !== '' && Number.isFinite(Number(str))
}
