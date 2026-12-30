export { useDraft }

import { type RefObject, useEffect, useRef, useState } from 'react'
import { wait } from '../demo/useTeammate'
import { useActive } from '../useActive'

const START_PAUSE = 1200
const LETTER_TIME = 75
const READING_TIME = 2800

type Options = {
  /** What is written by itself, one after the other */
  script: string[]
  /** Resolves once everyone can see what it did */
  onSend: (text: string) => Promise<void>
}

/** A text field that writes and sends by itself, until the visitor uses it */
function useDraft(ref: RefObject<Element | null>, { script, onSend }: Options) {
  const isActive = useActive(ref)
  const [draft, setDraft] = useState('')
  const [isYourTurn, setIsYourTurn] = useState(false)
  const playedCount = useRef(0)

  const send = async (text: string) => {
    setDraft('')
    await onSend(text)
  }
  const play = async (signal: AbortSignal) => {
    await wait(START_PAUSE)
    while (!signal.aborted && playedCount.current < script.length) {
      const text = script[playedCount.current]
      for (let length = 1; length <= text.length; length++) {
        setDraft(text.slice(0, length))
        await wait(LETTER_TIME)
        if (signal.aborted) return
      }
      playedCount.current++
      await send(text)
      await wait(READING_TIME)
    }
  }
  useEffect(() => {
    if (!isActive || isYourTurn) return
    const events = new AbortController()
    void play(events.signal)
    return () => events.abort()
  }, [isActive, isYourTurn])

  const onFocus = () => {
    if (isYourTurn) return
    setIsYourTurn(true)
    setDraft('')
  }
  const onChange = (event: React.ChangeEvent<HTMLInputElement>) => setDraft(event.target.value)
  const onSubmit = (event: React.FormEvent) => {
    event.preventDefault()
    const text = draft.trim()
    if (isYourTurn && text) send(text)
  }
  return { onSubmit, input: { value: draft, onFocus, onChange } }
}
