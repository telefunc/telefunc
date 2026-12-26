export { AnswerDemo }

import React, { useRef, useState } from 'react'
import { TEAMMATE, YOU, useSync } from './useSync'
import { useTeammate, wait } from './useTeammate'
import { Window } from './Window'

const question = 'What did customers ask for this week?'
const answer = 'Three things came up most:\n1. Exporting invoices\n2. A faster search\n3. Signing in on Safari'
const words = answer.split(' ')

function AnswerDemo() {
  const ref = useRef<HTMLDivElement>(null)
  const { windows, send, getVisible } = useSync<'question' | 'word'>()
  const [isAnswering, setIsAnswering] = useState(false)
  const wasAsked = useRef(false)

  const ask = async (person: number) => {
    if (isAnswering) return
    wasAsked.current = true
    setIsAnswering(true)
    send(person, 'question')
    for (const _ of words) {
      await wait(130)
      send(person, 'word')
    }
    setIsAnswering(false)
  }
  useTeammate(ref, async () => {
    if (wasAsked.current) return wait(1000)
    await ask(TEAMMATE)
  })

  return (
    <div ref={ref} className="windows">
      <AnswerWindow
        ref={windows[YOU]}
        name="You"
        events={getVisible(YOU)}
        isAnswering={isAnswering}
        onAsk={() => ask(YOU)}
      />
      <AnswerWindow
        ref={windows[TEAMMATE]}
        name="Your teammate"
        events={getVisible(TEAMMATE)}
        isAnswering={isAnswering}
        onAsk={() => ask(TEAMMATE)}
      />
    </div>
  )
}

type Props = { name: string; events: ('question' | 'word')[]; isAnswering: boolean; onAsk: () => void }

const AnswerWindow = React.forwardRef<HTMLDivElement, Props>(function AnswerWindow(props, ref) {
  const { name, events, isAnswering, onAsk } = props
  const start = events.lastIndexOf('question')
  const text = words.slice(0, events.length - start - 1).join(' ')
  return (
    <Window ref={ref} name={name}>
      <div className="window-body answer">
        {start >= 0 && (
          <>
            <p className="answer-question">{question}</p>
            <p className="answer-text">{text}</p>
          </>
        )}
        <div className="answer-ask">
          <span>{question}</span>
          <button type="button" className="demo-button" aria-disabled={isAnswering} onClick={onAsk}>
            Ask
          </button>
        </div>
      </div>
    </Window>
  )
})
