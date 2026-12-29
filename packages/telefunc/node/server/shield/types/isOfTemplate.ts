export { isOfTemplate, isNumberText }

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
    let end = rest.indexOf(separator)
    if (separator === '') end = 1
    if (end === -1 || end > rest.length) return false
    if (!isOfPlaceholder(rest.slice(0, end), placeholders[i])) return false
    rest = rest.slice(end + separator.length)
  }
  return isOfPlaceholder(rest, placeholders.at(-1))
}

const BIGINT_TEXT = /^(0|-?[1-9]\d*)$/

function isOfPlaceholder(text: string, placeholder: string | undefined): boolean {
  if (placeholder === 'number') return isNumberText(text)
  if (placeholder === 'bigint') return BIGINT_TEXT.test(text)
  return true
}

/** Whether `text` is what `String()` writes for a number: `1000`, not `1e3` */
function isNumberText(text: string): boolean {
  const number = Number(text)
  return Number.isFinite(number) && String(number) === text
}
