export { Stage }

import React, { useRef, useState } from 'react'
import { flushSync } from 'react-dom'
import { Tabs } from '../Tabs'
import { AnswerDemo } from './AnswerDemo'
import { BoardDemo } from './BoardDemo'
import { DocumentDemo } from './DocumentDemo'
import { PollDemo } from './PollDemo'
import { swap } from './swap'
import './demo.css'

const demos = [
  { name: 'Board', hint: 'Drag a card, or click it to open it.', Demo: BoardDemo },
  { name: 'Document', hint: 'Write or select. Both screens show it.', Demo: DocumentDemo },
  { name: 'Live data', hint: 'Vote, and the screen in the meeting room changes.', Demo: PollDemo },
  { name: 'AI answer', hint: 'Press Ask. Both screens show the answer.', Demo: AnswerDemo },
]
const DOCUMENT = 1

/** Two windows of one app. A change in one reaches the other through the page's background. */
function Stage() {
  const ref = useRef<HTMLElement>(null)
  const [current, setCurrent] = useState(0)
  const [cardId, setCardId] = useState('notes')
  const [isFocused, setIsFocused] = useState(false)
  // The demos follow each other until the visitor uses one
  const [isTour, setIsTour] = useState(true)
  const [isOpened, setIsOpened] = useState(false)
  const stopTour = () => setIsTour(false)

  const { name, hint, Demo } = demos[current]
  const show = (next: number) => {
    if (!ref.current || next === current) return
    swap(ref.current, () => {
      setIsOpened(true)
      setCurrent(next)
    })
  }
  const openCard = (id: string, isKeyboard = false) => {
    setIsFocused(isKeyboard)
    // The card has to be marked before it grows into its document
    flushSync(() => setCardId(id))
    show(DOCUMENT)
  }
  const onEnd = () => {
    if (isTour) show((current + 1) % demos.length)
  }
  return (
    // Not `onPointerDown`: it also fires when a finger scrolls the page
    <section
      ref={ref}
      className="stage"
      data-opened={isOpened}
      onPointerUp={stopTour}
      onClick={stopTour}
      onKeyDown={stopTour}
      onFocus={stopTour}
    >
      <Tabs
        names={demos.map((demo) => demo.name)}
        current={name}
        onChange={(name) => {
          setIsFocused(false)
          show(demos.findIndex((demo) => demo.name === name))
        }}
      />
      <p key={hint} className="stage-hint">
        {hint}
      </p>
      <Demo cardId={cardId} isTour={isTour} isFocused={isFocused} onOpenCard={openCard} onEnd={onEnd} />
    </section>
  )
}
