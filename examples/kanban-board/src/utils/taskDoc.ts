export { readTaskText, newTaskDoc }

import * as Y from 'yjs'
import { COLLAPSE_WHITESPACE } from '../board'

const BLOCK_NODES = new Set([
  'paragraph',
  'listItem',
  'heading',
  'blockquote',
  'codeBlock',
  'bulletList',
  'orderedList',
])

/** Projects plain `title` and `description` strings from a TipTap `Y.Doc`, stripping rich-text marks. */
function readTaskText(doc: Y.Doc): { title: string; description: string } {
  return {
    title: xmlText(doc.getXmlFragment('title')).replace(COLLAPSE_WHITESPACE, ' ').trim(),
    description: xmlText(doc.getXmlFragment('description')).trim(),
  }
}

/** The document of a task that nobody has edited yet: the same bytes each time, so that its text is never doubled. */
function newTaskDoc(task: { id: string; title: string; description: string }): Uint8Array {
  const doc = new Y.Doc()
  doc.clientID = hash31(`${task.id}\0${task.title}\0${task.description}`)
  if (task.title) appendParagraphs(doc.getXmlFragment('title'), [task.title])
  if (task.description) appendParagraphs(doc.getXmlFragment('description'), task.description.split('\n'))
  return Y.encodeStateAsUpdate(doc)
}

function xmlText(node: Y.XmlFragment | Y.XmlElement | Y.XmlText | Y.XmlHook): string {
  if (node instanceof Y.XmlText) {
    let text = ''
    for (const { insert } of node.toDelta()) {
      if (typeof insert === 'string') text += insert
    }
    return text
  }
  if (!(node instanceof Y.XmlFragment)) return ''
  if (node instanceof Y.XmlElement && node.nodeName === 'hardBreak') return '\n'
  const children = node.toArray()
  const hasBlocks =
    !(node instanceof Y.XmlElement) || children.some((c) => c instanceof Y.XmlElement && BLOCK_NODES.has(c.nodeName))
  const text = children.map(xmlText)
  if (hasBlocks) return text.join('\n')
  return text.join('')
}

function appendParagraphs(fragment: Y.XmlFragment, lines: string[]): void {
  for (const line of lines) {
    const p = new Y.XmlElement('paragraph')
    if (line) p.insert(0, [new Y.XmlText(line)])
    fragment.insert(fragment.length, [p])
  }
}

function hash31(text: string): number {
  let h = 2166136261
  for (let i = 0; i < text.length; i++) h = Math.imul(h ^ text.charCodeAt(i), 16777619)
  return h >>> 1 || 1
}
