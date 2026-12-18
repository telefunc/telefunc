export { encodeTaskDoc, applyTaskDoc, readTaskText, seedTaskDoc }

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

function encodeTaskDoc(doc: Y.Doc): string {
  const bytes = Y.encodeStateAsUpdate(doc)
  let binary = ''
  for (let i = 0; i < bytes.length; i += 0x8000) binary += String.fromCharCode(...bytes.subarray(i, i + 0x8000))
  return btoa(binary)
}

function applyTaskDoc(doc: Y.Doc, encoded: string): void {
  Y.applyUpdate(
    doc,
    Uint8Array.from(atob(encoded), (ch) => ch.charCodeAt(0)),
  )
}

/** Projects plain `title` and `description` strings from a TipTap `Y.Doc`, stripping rich-text marks. */
function readTaskText(doc: Y.Doc): { title: string; description: string } {
  return {
    title: xmlText(doc.getXmlFragment('title')).replace(COLLAPSE_WHITESPACE, ' ').trim(),
    description: xmlText(doc.getXmlFragment('description')).trim(),
  }
}

/** Loads persisted Yjs bytes, or seeds TipTap fragments deterministically so concurrent opens never double text. */
function seedTaskDoc(doc: Y.Doc, row: { id: string; title: string; description: string; yjsState: string }): void {
  if (row.yjsState) {
    applyTaskDoc(doc, row.yjsState)
    return
  }
  const seed = new Y.Doc()
  try {
    seed.clientID = hash31(`${row.id}\0${row.title}\0${row.description}`)
    appendParagraphs(seed.getXmlFragment('title'), row.title ? [row.title] : [])
    appendParagraphs(seed.getXmlFragment('description'), row.description ? row.description.split('\n') : [])
    Y.applyUpdate(doc, Y.encodeStateAsUpdate(seed))
  } finally {
    seed.destroy()
  }
}

function xmlText(node: Y.XmlFragment | Y.XmlElement | Y.XmlText | Y.XmlHook): string {
  if (node instanceof Y.XmlText) {
    return (node.toDelta() as Array<{ insert?: unknown }>)
      .map((op) => (typeof op.insert === 'string' ? op.insert : ''))
      .join('')
  }
  if (!(node instanceof Y.XmlFragment)) return ''
  if (node instanceof Y.XmlElement && node.nodeName === 'hardBreak') return '\n'
  const children = node.toArray()
  const hasBlocks =
    !(node instanceof Y.XmlElement) || children.some((c) => c instanceof Y.XmlElement && BLOCK_NODES.has(c.nodeName))
  return children.map(xmlText).join(hasBlocks ? '\n' : '')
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
