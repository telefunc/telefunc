export { getDocument }
export { createEdit }
export type { Edit, Selection }

type Char = { id: string; value: string }
/** An offset in the text is kept as the character before it, so it stays right when the other person writes */
type Edit = {
  person: number
  removed: string[]
  after: string
  added: Char[]
  selection: { from: string; to: string }
}
type Selection = { from: number; to: number }
type Document = { chars: Char[]; text: string; selections: (Selection | undefined)[] }

const START = 'start'
let editCount = 0

/** Two windows that have the same edits in the same order show the same text */
function getDocument(startText: string, edits: Edit[]): Document {
  const all = createChars(startText, START)
  const removed = new Set<string>()
  for (const edit of edits) {
    edit.removed.forEach((id) => removed.add(id))
    all.splice(indexAfter(all, edit.after), 0, ...edit.added)
  }
  const isVisible = ({ id }: Char) => !removed.has(id)
  const chars = all.filter(isVisible)
  const getOffset = (id: string) => all.slice(0, indexAfter(all, id)).filter(isVisible).length
  const selections = [0, 1].map((person) => {
    const last = edits.findLast((edit) => edit.person === person)
    if (!last) return
    return { from: getOffset(last.selection.from), to: getOffset(last.selection.to) }
  })
  return { chars, text: chars.map(({ value }) => value).join(''), selections }
}

/** What the person changed, given the text and the selection they have now */
function createEdit(person: number, before: Document, newText: string, selection: Selection): Edit {
  const { chars, text } = before
  const { from, to } = selection
  let end = 0
  const maxEnd = Math.min(text.length, newText.length - to)
  while (end < maxEnd && text.at(-1 - end) === newText.at(-1 - end)) end++
  let start = 0
  const maxStart = Math.min(text.length, newText.length) - end
  while (start < maxStart && text[start] === newText[start]) start++

  const added = createChars(newText.slice(start, newText.length - end), `edit${editCount++}`)
  const newChars = [...chars.slice(0, start), ...added, ...chars.slice(text.length - end)]
  return {
    person,
    removed: chars.slice(start, text.length - end).map(({ id }) => id),
    after: getIdBefore(chars, start),
    added,
    selection: { from: getIdBefore(newChars, from), to: getIdBefore(newChars, to) },
  }
}

function createChars(text: string, id: string): Char[] {
  return text.split('').map((value, i) => ({ id: `${id}-${i}`, value }))
}

function getIdBefore(chars: Char[], offset: number) {
  return chars[offset - 1]?.id ?? START
}

function indexAfter(chars: Char[], id: string) {
  return chars.findIndex((char) => char.id === id) + 1
}
