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
  for (const [i, separator] of separators.entries()) {
    const end = findEnd(rest, separator)
    if (end === -1) return false
    if (!isOfPlaceholder(rest.slice(0, end), placeholders[i])) return false
    rest = rest.slice(end + separator.length)
  }
  return isOfPlaceholder(rest, placeholders.at(-1))
}

/** Where the first placeholder in `rest` ends, -1 if nothing does */
function findEnd(rest: string, separator: string): number {
  if (separator !== '') return rest.indexOf(separator)
  // An emoji is one character, with a `length` of 2.
  const [character] = rest
  return character?.length ?? -1
}

const BIGINT_TEXT = /^(0|-?[1-9]\d*)$/

function isOfPlaceholder(text: string, placeholder: string | undefined): boolean {
  if (placeholder === 'number') return isNumberText(text)
  if (placeholder === 'bigint') return BIGINT_TEXT.test(text)
  return true
}

/** Whether `Number()` reads a number: `05` and `1e3` too, as in TypeScript */
function isNumberText(text: string): boolean {
  return text !== '' && Number.isFinite(Number(text))
}
