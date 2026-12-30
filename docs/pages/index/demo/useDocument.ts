export { useDocument }
export { type }
export { select }
export { goToEnd }
export type { Round }

import { type RefObject, useRef } from 'react'
import { createEdit, type Edit, getDocument, type Selection } from './document'
import { TEAMMATE, YOU, useSync } from './useSync'
import { useTeammate, wait } from './useTeammate'

/** Between the rounds, to read what changed */
const PAUSE = 1600

type State = { text: string; selection: Selection }
type Step = { pause: number; run: (state: State) => State }
/** Both write at the same time, in different places */
type Round = { yours: Step[]; teammates: Step[] }
type Options = { text: string; rounds: Round[]; onEnd?: () => void }

/** One text that two people write in. Each writes by themselves, until the visitor writes for them. */
function useDocument(ref: RefObject<HTMLElement | null>, { text: startText, rounds, onEnd = () => {} }: Options) {
  const { windows, send, getVisible } = useSync<Edit>()
  const documents = [getDocument(startText, getVisible(YOU)), getDocument(startText, getVisible(TEAMMATE))]
  const latest = useRef(documents)
  latest.current = documents
  const change = (person: number, { text, selection }: State) => {
    void send(person, createEdit(person, latest.current[person], text, selection))
  }

  const playedCount = useRef(0)
  const isTakenOver = useRef([false, false])
  const write = async (person: number, steps: Step[]) => {
    for (const { pause, run } of steps) {
      if (isTakenOver.current[person]) return
      const { text, selections } = latest.current[person]
      const selection = selections[person] ?? { from: 0, to: 0 }
      change(person, run({ text, selection }))
      await wait(pause)
    }
  }
  const act = async () => {
    const round = rounds[playedCount.current]
    if (!round) return 'end'
    playedCount.current++
    await Promise.all([write(YOU, round.yours), write(TEAMMATE, round.teammates)])
    await wait(PAUSE)
  }
  useTeammate(ref, act, onEnd)

  /** What the visitor writes on one of the screens */
  const getEditor = (person: number) => ({
    person,
    document: documents[person],
    onChange: (text: string, selection: Selection) => {
      isTakenOver.current[person] = true
      change(person, { text, selection })
    },
  })
  return { windows, getEditor }
}

function type(text: string, pause: number): Step[] {
  return text.split('').map((letter) => ({
    pause,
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
