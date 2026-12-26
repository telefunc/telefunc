export { Stage }

import React, { useState } from 'react'
import { AnswerDemo } from './AnswerDemo'
import { BoardDemo } from './BoardDemo'
import { DocumentDemo } from './DocumentDemo'
import { OrdersDemo } from './OrdersDemo'
import './demo.css'

const demos = [
  { name: 'Board', hint: 'Drag a card. It moves on both screens.', Demo: BoardDemo },
  { name: 'Document', hint: 'Write something. Both screens show it.', Demo: DocumentDemo },
  { name: 'Live data', hint: 'Place an order. Both screens count it.', Demo: OrdersDemo },
  { name: 'AI answer', hint: 'Ask the question. Both screens show the answer.', Demo: AnswerDemo },
]

/** Two windows of one app. A change in one reaches the other through the page's background. */
function Stage() {
  const [current, setCurrent] = useState(demos[0])
  const { hint, Demo } = current
  return (
    <section className="stage">
      <div className="stage-tabs">
        {demos.map((demo) => (
          <button key={demo.name} type="button" aria-pressed={demo === current} onClick={() => setCurrent(demo)}>
            {demo.name}
          </button>
        ))}
      </div>
      <p className="stage-hint">{hint}</p>
      <Demo />
    </section>
  )
}
