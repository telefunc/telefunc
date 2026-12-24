export { RichTextField }

import { useEffect, useRef } from 'react'
import { EditorContent, Node, useEditor, type Editor } from '@tiptap/react'
import StarterKit from '@tiptap/starter-kit'
import Collaboration from '@tiptap/extension-collaboration'
import CollaborationCaret from '@tiptap/extension-collaboration-caret'
import Placeholder from '@tiptap/extension-placeholder'
import type * as Y from 'yjs'
import type { Awareness } from 'y-protocols/awareness'
import { COLLAPSE_WHITESPACE } from './board'

type CaretUser = { name?: string; color?: string; ink?: string }

// Single-paragraph plain-text schema so Title stays single-line and never admits rich blocks or links.
const SingleLineDoc = Node.create({ name: 'doc', topNode: true, content: 'paragraph' })
const PlainParagraph = Node.create({
  name: 'paragraph',
  group: 'block',
  content: 'text*',
  parseHTML: () => [{ tag: 'p' }],
  renderHTML: () => ['p', 0],
})
const PlainText = Node.create({ name: 'text', group: 'inline' })

const TOOLS: Array<{ label: string; title: string; mark: string; run: (editor: Editor) => void }> = [
  { label: 'B', title: 'Bold', mark: 'bold', run: (e) => e.chain().focus().toggleBold().run() },
  { label: 'I', title: 'Italic', mark: 'italic', run: (e) => e.chain().focus().toggleItalic().run() },
  { label: '</>', title: 'Code', mark: 'code', run: (e) => e.chain().focus().toggleCode().run() },
  { label: '• List', title: 'Bullet list', mark: 'bulletList', run: (e) => e.chain().focus().toggleBulletList().run() },
  {
    label: '1. List',
    title: 'Numbered list',
    mark: 'orderedList',
    run: (e) => e.chain().focus().toggleOrderedList().run(),
  },
]

/** Collaborative TipTap editor bound to one fragment of a `@telefunc/yjs` `Y.Doc` and the tab's `Awareness` of it, once it has one. */
function RichTextField({
  doc,
  field,
  awareness,
  user,
  placeholder,
  autoFocus,
  disabled,
  ariaLabel,
  onSubmit,
}: {
  doc: Y.Doc
  field: 'title' | 'description'
  awareness: Awareness | undefined
  user: CaretUser | undefined
  placeholder?: string
  autoFocus?: boolean
  disabled?: boolean
  ariaLabel: string
  onSubmit?: () => void
}) {
  const isTitle = field === 'title'
  const submitRef = useRef(onSubmit)
  submitRef.current = onSubmit
  const disabledRef = useRef(Boolean(disabled))
  disabledRef.current = Boolean(disabled)

  const editor = useEditor(
    {
      editable: !disabled,
      autofocus: autoFocus ? 'end' : false,
      shouldRerenderOnTransaction: !isTitle,
      extensions: [
        ...(isTitle
          ? [SingleLineDoc, PlainParagraph, PlainText]
          : [
              StarterKit.configure({
                undoRedo: false,
                heading: false,
                blockquote: false,
                codeBlock: false,
                horizontalRule: false,
              }),
            ]),
        Collaboration.configure({ document: doc, field }),
        ...(awareness && user
          ? [CollaborationCaret.configure({ provider: { awareness }, user, render: renderCaret })]
          : []),
        ...(placeholder ? [Placeholder.configure({ placeholder })] : []),
      ],
      editorProps: {
        attributes: {
          class: isTitle ? 'editor__content editor__content--single' : 'editor__content',
          role: 'textbox',
          'aria-label': ariaLabel,
          ...(isTitle ? {} : { 'aria-multiline': 'true' }),
        },
        // The editor would keep Escape to itself, and the dialog stay open.
        handleDOMEvents: { keydown: (_view, event) => event.key === 'Escape' },
        handleKeyDown: isTitle
          ? (_view, event) => {
              if (event.key !== 'Enter') return false
              event.preventDefault()
              if (!disabledRef.current) submitRef.current?.()
              return true
            }
          : undefined,
        handlePaste: isTitle
          ? (view, event) => {
              event.preventDefault()
              const plain = event.clipboardData?.getData('text/plain') ?? ''
              const raw = plain || htmlToPlainText(event.clipboardData?.getData('text/html') ?? '')
              const clean = raw.replace(COLLAPSE_WHITESPACE, ' ').trim()
              if (clean) view.dispatch(view.state.tr.insertText(clean))
              return true
            }
          : undefined,
      },
    },
    [doc, awareness, field],
  )

  useEffect(() => {
    editor?.setEditable(!disabled, false)
  }, [editor, disabled])

  return (
    <div className={isTitle ? 'editor editor--single' : 'editor'}>
      {!isTitle && editor && (
        <div className="editor__toolbar" role="toolbar" aria-label="Formatting">
          {TOOLS.map(({ label, title, mark, run }) => {
            const active = editor.isActive(mark)
            return (
              <button
                key={mark}
                type="button"
                className={active ? 'editor__tool editor__tool--active' : 'editor__tool'}
                title={title}
                aria-label={title}
                aria-pressed={active}
                disabled={disabled}
                onMouseDown={(event) => event.preventDefault()}
                onClick={() => run(editor)}
              >
                {label}
              </button>
            )
          })}
        </div>
      )}
      <EditorContent editor={editor} />
    </div>
  )
}

function htmlToPlainText(html: string): string {
  if (!html) return ''
  const parsed = new DOMParser().parseFromString(html, 'text/html')
  for (const el of parsed.body.querySelectorAll('p, div, li, br, h1, h2, h3, h4, h5, h6')) {
    el.insertAdjacentText('afterend', ' ')
  }
  return parsed.body.textContent ?? ''
}

function renderCaret(user: CaretUser): HTMLElement {
  const caret = document.createElement('span')
  caret.className = 'collaboration-carets__caret'
  caret.style.borderColor = user.color ?? '#4f46e5'
  if (user.name) {
    const label = document.createElement('span')
    label.className = 'collaboration-carets__label'
    label.style.backgroundColor = user.color ?? '#4f46e5'
    label.style.color = user.ink ?? '#ffffff'
    label.textContent = user.name
    caret.appendChild(label)
  }
  return caret
}
