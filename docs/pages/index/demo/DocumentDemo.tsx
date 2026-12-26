export { DocumentDemo }

import React, { useRef } from 'react'
import { cards } from './board'
import { createEdit, type Edit, getDocument, type Selection } from './document'
import { DocumentWindow } from './DocumentWindow'
import { TEAMMATE, YOU, useSync } from './useSync'
import { type DemoProps, useTeammate, wait } from './useTeammate'

type State = { text: string; selection: Selection }
type Step = { pause: number; run: (state: State) => State }

const teammateSteps: Step[] = [
  { pause: 1100, run: select('Thursday') },
  ...type('Friday'),
  { pause: 700, run: goToEnd },
  ...type('\nI’ll tell the customers.'),
  { pause: 2500, run: select('customers') },
]

function DocumentDemo({ cardId, isFocused, onEnd }: DemoProps) {
  const ref = useRef<HTMLDivElement>(null)
  const { windows, send, getVisible } = useSync<Edit>()
  const card = cards.find(({ id }) => id === cardId) ?? cards[0]
  const documents = [getDocument(card.text, getVisible(YOU)), getDocument(card.text, getVisible(TEAMMATE))]
  const change = (person: number, { text, selection }: State) => {
    send(person, createEdit(person, documents[person], text, selection))
  }

  const step = useRef(0)
  const act = async () => {
    const { text, selections } = documents[TEAMMATE]
    const next = teammateSteps[step.current]
    if (!next) return 'end'
    step.current++
    change(TEAMMATE, next.run({ text, selection: selections[TEAMMATE] ?? { from: 0, to: 0 } }))
    await wait(next.pause)
  }
  useTeammate(ref, act, onEnd)

  return (
    <div ref={ref} className="windows">
      <DocumentWindow
        ref={windows[YOU]}
        name="You"
        card={card}
        person={YOU}
        document={documents[YOU]}
        isFocused={isFocused}
        onChange={(text, selection) => {
          // What the teammate was about to change may be gone
          if (text.length < documents[YOU].text.length) step.current = teammateSteps.length
          change(YOU, { text, selection })
        }}
      />
      <DocumentWindow
        ref={windows[TEAMMATE]}
        name="Your teammate"
        card={card}
        person={TEAMMATE}
        document={documents[TEAMMATE]}
        onChange={(text, selection) => {
          // The visitor writes for the teammate from here on
          step.current = teammateSteps.length
          change(TEAMMATE, { text, selection })
        }}
      />
    </div>
  )
}

function type(text: string): Step[] {
  return text.split('').map((letter) => ({
    pause: 85,
    run: ({ text, selection: { from, to } }) => ({
      text: text.slice(0, from) + letter + text.slice(to),
      selection: { from: from + 1, to: from + 1 },
    }),
  }))
}

function select(word: string) {
  return (state: State) => {
    const from = state.text.indexOf(word)
    if (from === -1) return goToEnd(state)
    return { ...state, selection: { from, to: from + word.length } }
  }
}

function goToEnd({ text }: State) {
  return { text, selection: { from: text.length, to: text.length } }
}
