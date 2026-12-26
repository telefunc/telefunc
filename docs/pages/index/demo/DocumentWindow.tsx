export { DocumentWindow }

import React, { useEffect, useLayoutEffect, useRef } from 'react'
import type { Selection } from './document'
import { Window } from './Window'

const people = ['You', 'Teammate']

type Props = {
  name: string
  person: number
  card: { title: string; tag: string }
  document: { text: string; selections: (Selection | undefined)[] }
  onChange: (text: string, selection: Selection) => void
}

const DocumentWindow = React.forwardRef<HTMLDivElement, Props>(function DocumentWindow(props, ref) {
  const { name, person, card, document, onChange } = props
  const { text, selections } = document
  return (
    <Window ref={ref} name={name}>
      <div className="window-body document" data-opened>
        <span className="card-tag" data-tag={card.tag}>
          {card.tag}
        </span>
        <strong>{card.title}</strong>
        <div className="document-text">
          {selections.map((selection, other) => {
            if (!selection) return null
            return (
              <SelectionMark key={people[other]} {...{ text, selection }} person={other} isOwn={other === person} />
            )
          })}
          <Editor title={card.title} text={text} selection={selections[person]} onChange={onChange} />
        </div>
      </div>
    </Window>
  )
})

type EditorProps = { title: string; text: string; selection?: Selection; onChange: Props['onChange'] }

function Editor({ title, text, selection, onChange }: EditorProps) {
  const ref = useRef<HTMLTextAreaElement>(null)

  const onSelect = useRef(() => {})
  onSelect.current = () => {
    const editor = ref.current
    if (!editor || editor !== document.activeElement || editor.value !== text) return
    const { selectionStart: from, selectionEnd: to } = editor
    if (selection?.from === from && selection.to === to) return
    onChange(text, { from, to })
  }
  useEffect(() => {
    // Unlike React's onSelect, this also fires while the mouse is still selecting
    const listener = () => onSelect.current()
    document.addEventListener('selectionchange', listener)
    return () => document.removeEventListener('selectionchange', listener)
  }, [])

  // The browser moves the cursor to the end when the other person writes
  useLayoutEffect(() => {
    const editor = ref.current
    if (!editor || editor !== document.activeElement || !selection) return
    editor.setSelectionRange(selection.from, selection.to, editor.selectionDirection)
  }, [text])

  return (
    <textarea
      ref={ref}
      aria-label={title}
      maxLength={300}
      spellCheck={false}
      value={text}
      onChange={({ target }) => onChange(target.value, { from: target.selectionStart, to: target.selectionEnd })}
    />
  )
}

type MarkProps = { text: string; selection: Selection; person: number; isOwn: boolean }

/** Lies under the text, and shows what the person selected and where they write */
function SelectionMark({ text, selection: { from, to }, person, isOwn }: MarkProps) {
  return (
    <div className="document-selection" data-person={person} data-own={isOwn} aria-hidden="true">
      {text.slice(0, from)}
      <mark>{text.slice(from, to)}</mark>
      <span className="document-caret">{!isOwn && <span key={`${from}-${to}`}>{people[person]}</span>}</span>
      {text.slice(to)}
      {/* Gives an empty last line its height */}
      {'\u200b'}
    </div>
  )
}
