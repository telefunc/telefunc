export { DocumentDemo }

import React, { useRef } from 'react'
import { cards } from './board'
import { DocumentWindow } from './DocumentWindow'
import { type Round, goToEnd, select, type, useDocument } from './useDocument'
import { TEAMMATE, YOU } from './useSync'
import type { DemoProps } from './useTeammate'

const rounds: Round[] = [
  {
    yours: [{ pause: 700, run: goToEnd }, ...type('\nI’ll tell the customers.', 105)],
    teammates: [{ pause: 700, run: select('Thursday') }, ...type('Friday morning', 150)],
  },
  {
    yours: [{ pause: 1100, run: select('customers') }, ...type('support team', 150)],
    teammates: [{ pause: 700, run: goToEnd }, ...type('\nThen I’ll update the help page.', 95)],
  },
]

function DocumentDemo({ cardId, isFocused, onEnd }: DemoProps) {
  const ref = useRef<HTMLDivElement>(null)
  const card = cards.find(({ id }) => id === cardId) ?? cards[0]
  const { windows, getEditor } = useDocument(ref, { text: card.text, rounds, onEnd })
  return (
    <div ref={ref} className="windows">
      <DocumentWindow ref={windows[YOU]} name="You" card={card} isFocused={isFocused} {...getEditor(YOU)} />
      <DocumentWindow ref={windows[TEAMMATE]} name="Your teammate" card={card} {...getEditor(TEAMMATE)} />
    </div>
  )
}
