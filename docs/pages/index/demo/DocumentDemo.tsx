export { DocumentDemo }

import React, { useRef } from 'react'
import { TEAMMATE, YOU, useSync } from './useSync'
import { useTeammate, wait } from './useTeammate'
import { Window } from './Window'

type Edit = { writer: number; text: string }

const startTexts = ['The new version goes out on Thursday.', '']
const teammateText = 'I’ll update the release notes and the pricing page.'

function DocumentDemo() {
  const ref = useRef<HTMLDivElement>(null)
  const { windows, send, getVisible } = useSync<Edit>()

  const typed = useRef(0)
  useTeammate(ref, async () => {
    if (typed.current === teammateText.length) return wait(1000)
    typed.current++
    send(TEAMMATE, { writer: TEAMMATE, text: teammateText.slice(0, typed.current) })
    await wait(90)
  })
  const write = (person: number, text: string) => {
    // The script stops when the visitor writes for the teammate
    if (person === TEAMMATE) typed.current = teammateText.length
    send(person, { writer: person, text })
  }

  return (
    <div ref={ref} className="windows">
      <DocumentWindow
        ref={windows[YOU]}
        name="You"
        person={YOU}
        edits={getVisible(YOU)}
        onWrite={(text) => write(YOU, text)}
      />
      <DocumentWindow
        ref={windows[TEAMMATE]}
        name="Your teammate"
        person={TEAMMATE}
        edits={getVisible(TEAMMATE)}
        onWrite={(text) => write(TEAMMATE, text)}
      />
    </div>
  )
}

type Props = { name: string; person: number; edits: Edit[]; onWrite: (text: string) => void }

const DocumentWindow = React.forwardRef<HTMLDivElement, Props>(function DocumentWindow(props, ref) {
  const { name, person, edits, onWrite } = props
  const texts = startTexts.map((start, writer) => {
    const last = edits.filter((edit) => edit.writer === writer).at(-1)
    return last?.text ?? start
  })
  return (
    <Window ref={ref} name={name}>
      <div className="window-body document">
        <strong>Launch plan</strong>
        {texts.map((text, writer) => {
          if (writer === person) return <Editor key={writer} text={text} onWrite={onWrite} />
          return (
            <p key={writer} className="document-other">
              {text}
              <span className="document-caret" data-writer={writer} />
            </p>
          )
        })}
      </div>
    </Window>
  )
})

function Editor({ text, onWrite }: { text: string; onWrite: (text: string) => void }) {
  return (
    <label className="document-own">
      <span className="sr-only">Your paragraph</span>
      <textarea
        rows={2}
        maxLength={75}
        placeholder="Write something"
        value={text}
        onChange={(event) => onWrite(event.target.value.replaceAll('\n', ' '))}
      />
    </label>
  )
}
