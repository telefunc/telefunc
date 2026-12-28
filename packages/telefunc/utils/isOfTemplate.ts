export { isOfTemplate }

/** Whether `str` is of the template literal type that has `placeholders` between `texts`: `user_${number}` is
 *  `['user_', '']` and `['number']`.
 *
 *  As in TypeScript, a placeholder ends where the text after it first occurs, or after one character if another
 *  placeholder follows it. */
function isOfTemplate(str: string, texts: string[], placeholders: string[]): boolean {
  const [head = '', ...separators] = texts
  const tail = separators.pop() ?? ''
  if (str.length < head.length + tail.length || !str.startsWith(head) || !str.endsWith(tail)) return false
  let rest = str.slice(head.length, str.length - tail.length)
  const values: string[] = []
  for (const separator of separators) {
    let end = rest.indexOf(separator)
    if (separator === '') end = 1
    if (end === -1 || end > rest.length) return false
    values.push(rest.slice(0, end))
    rest = rest.slice(end + separator.length)
  }
  values.push(rest)
  return values.every((value, i) => isOfPlaceholder(value, placeholders[i]))
}

function isOfPlaceholder(value: string, placeholder: string | undefined): boolean {
  const number = Number(value)
  if (placeholder === 'number') return value !== '' && Number.isFinite(number)
  // `Number()` reads an integer of 309 digits or more as `Infinity`
  if (placeholder === 'bigint') return value !== '' && Math.trunc(number) === number
  return true
}
