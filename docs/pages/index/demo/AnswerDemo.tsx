export { AnswerDemo }

import React, { useRef, useState } from 'react'
import { TEAMMATE, YOU, useSync } from './useSync'
import { type DemoProps, usePress, useTeammate, wait } from './useTeammate'
import { Window } from './Window'

const chat = [
  {
    question: 'What did customers ask for this week?',
    words: 'Three things came up most:\n1. Exporting invoices\n2. A faster search\n3. Signing in on Safari'.split(' '),
  },
  {
    question: 'Which one should we build first?',
    words: 'Exporting invoices. More customers asked for it than for the other two combined.'.split(' '),
  },
]

function AnswerDemo({ onEnd }: DemoProps) {
  const ref = useRef<HTMLDivElement>(null)
  const { windows, send, getVisible } = useSync<'question' | 'word'>()
  const [isAnswering, setIsAnswering] = useState(false)
  const asked = useRef(0)

  const ask = async (person: number) => {
    if (isAnswering) return
    const { words } = chat[asked.current % chat.length]
    asked.current++
    setIsAnswering(true)
    send(person, 'question')
    await wait(1000)
    for (const _ of words) {
      await wait(140)
      send(person, 'word')
    }
    setIsAnswering(false)
  }
  const { isPressed, press } = usePress()
  const askOnce = async (signal: AbortSignal) => {
    if (isAnswering) return wait(3000)
    if (asked.current > 0) return 'end'
    await press()
    if (!signal.aborted && asked.current === 0) await ask(TEAMMATE)
    await wait(4000)
  }
  useTeammate(ref, askOnce, onEnd)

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
        isPressed={isPressed}
        onAsk={() => ask(TEAMMATE)}
      />
    </div>
  )
}

type Props = {
  name: string
  events: ('question' | 'word')[]
  isAnswering: boolean
  isPressed?: boolean
  onAsk: () => void
}

const AnswerWindow = React.forwardRef<HTMLDivElement, Props>(function AnswerWindow(props, ref) {
  const { name, events, isAnswering, isPressed, onAsk } = props
  const asked = events.filter((event) => event === 'question').length
  const current = chat[(asked - 1) % chat.length]
  const next = chat[asked % chat.length]
  const wordCount = events.length - events.lastIndexOf('question') - 1
  const isWriting = current && wordCount < current.words.length
  return (
    <Window ref={ref} name={name}>
      <div className="window-body answer">
        {current && (
          <>
            <p className="answer-question">{current.question}</p>
            <p className="answer-text">{current.words.slice(0, wordCount).join(' ')}</p>
          </>
        )}
        <div className="answer-ask">
          {isWriting && <span className="answer-placeholder">Ask a question</span>}
          {!isWriting && <span>{next.question}</span>}
          <button
            type="button"
            className="demo-button"
            data-pressed={isPressed}
            aria-disabled={isAnswering}
            onClick={onAsk}
          >
            Ask
          </button>
        </div>
      </div>
    </Window>
  )
})
