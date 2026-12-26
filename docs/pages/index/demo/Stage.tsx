export { Stage }

import React, { useState } from 'react'
import { flushSync } from 'react-dom'
import { Tabs } from '../Tabs'
import { AnswerDemo } from './AnswerDemo'
import { BoardDemo } from './BoardDemo'
import { DocumentDemo } from './DocumentDemo'
import { morph } from './morph'
import { OrdersDemo } from './OrdersDemo'
import './demo.css'

const demos = [
  { name: 'Board', hint: 'Drag a card, or click it to open it.', Demo: BoardDemo },
  { name: 'Document', hint: 'Write or select something. Both screens show it.', Demo: DocumentDemo },
  { name: 'Live data', hint: 'Place an order. Both screens count it.', Demo: OrdersDemo },
  { name: 'AI answer', hint: 'Press Ask. Both screens show the answer.', Demo: AnswerDemo },
]
const DOCUMENT = 1

/** Two windows of one app. A change in one reaches the other through the page's background. */
function Stage() {
  const [current, setCurrent] = useState(0)
  const [cardId, setCardId] = useState('notes')
  // The demos follow each other until the visitor uses one
  const [isTour, setIsTour] = useState(true)
  const stopTour = () => setIsTour(false)

  const { name, hint, Demo } = demos[current]
  const show = (next: number) => {
    if (next !== current) morph(() => setCurrent(next))
  }
  const openCard = (id: string) => {
    // The card has to be marked before it grows into its document
    flushSync(() => setCardId(id))
    show(DOCUMENT)
  }
  const onEnd = () => {
    if (isTour) show((current + 1) % demos.length)
  }
  return (
    <section className="stage" onPointerDown={stopTour} onKeyDown={stopTour}>
      <Tabs
        names={demos.map((demo) => demo.name)}
        current={name}
        onChange={(name) => show(demos.findIndex((demo) => demo.name === name))}
      />
      <p key={hint} className="stage-hint">
        {hint}
      </p>
      <Demo cardId={cardId} isTour={isTour} onOpenCard={openCard} onEnd={onEnd} />
    </section>
  )
}
