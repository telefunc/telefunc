export { DocumentWindow }
export { SharedText }

import React, { useEffect, useLayoutEffect, useRef } from 'react'
import type { Selection } from './document'
import { people } from './people'
import { Window } from './Window'

type SharedTextProps = {
  title: string
  person: number
  document: { text: string; selections: (Selection | undefined)[] }
  isFocused?: boolean
  onChange: (text: string, selection: Selection) => void
}
type Props = Omit<SharedTextProps, 'title'> & { name: string; card: { title: string; tag: string } }

const DocumentWindow = React.forwardRef<HTMLDivElement, Props>(function DocumentWindow(props, ref) {
  const { name, card, ...editor } = props
  return (
    <Window ref={ref} name={name}>
      <div className="window-body document" data-opened>
        <strong>{card.title}</strong>
        <span className="card-tag" data-tag={card.tag}>
          {card.tag}
        </span>
        <SharedText title={card.title} {...editor} />
      </div>
    </Window>
  )
})

/** The text, with what each person selected and where they write */
function SharedText({ title, person, document, isFocused, onChange }: SharedTextProps) {
  const { text, selections } = document
  return (
    <div className="document-text">
      {selections.map((selection, other) => {
        if (!selection) return null
        return <SelectionMark key={people[other].id} {...{ text, selection }} person={other} isOwn={other === person} />
      })}
      <Editor title={title} text={text} selection={selections[person]} isFocused={isFocused} onChange={onChange} />
    </div>
  )
}

type EditorProps = {
  title: string
  text: string
  selection?: Selection
  isFocused?: boolean
  onChange: Props['onChange']
}

function Editor({ title, text, selection, isFocused, onChange }: EditorProps) {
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
      autoFocus={isFocused}
      spellCheck={false}
      value={text}
      onChange={({ target }) => onChange(target.value, { from: target.selectionStart, to: target.selectionEnd })}
    />
  )
}

type MarkProps = { text: string; selection: Selection; person: number; isOwn: boolean }

/** Lies under the text, and shows what the person selected and where they write */
function SelectionMark({ text, selection: { from, to }, person, isOwn }: MarkProps) {
  // The name shows again when they go to another line
  const line = text.slice(0, from).split('\n').length
  return (
    <div className="document-selection" data-person={people[person].id} data-own={isOwn} aria-hidden="true">
      {text.slice(0, from)}
      <mark>{text.slice(from, to)}</mark>
      <span className="document-caret">{!isOwn && <span key={line}>{people[person].label}</span>}</span>
      {text.slice(to)}
      {/* Gives an empty last line its height */}
      {'\u200b'}
    </div>
  )
}
