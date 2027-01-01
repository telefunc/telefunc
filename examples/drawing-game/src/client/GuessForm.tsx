export { GuessForm }

import { ArrowUp } from 'lucide-react'
import { AnimatePresence } from 'motion/react'
import * as m from 'motion/react-m'
import { type FormEvent, useEffect, useRef, useState } from 'react'
import { LIMITS } from '../limits'
import type { Answers, GameState } from '../shared'
import type { GameClient, View } from './GameClient'
import { SPRING } from './motion'
import { Button } from './ui/button'
import { Input } from './ui/input'
import { hasSecret } from './wording'

type Props = { client: GameClient; view: View; state: GameState }

const NOTES: Partial<Record<Answers['guess'], string>> = {
  close: 'So close! Only you can see this.',
  correct: 'You got it!',
}

function GuessForm({ client, view, state }: Props) {
  const [note, setNote] = useState('')
  const input = useRef<HTMLInputElement>(null)

  // Ready to type as a drawing starts, without taking the focus from a page around this one.
  useEffect(() => {
    const hasKeyboard = matchMedia('(pointer: fine)').matches && document.hasFocus()
    if (state.phase === 'drawing' && hasKeyboard) input.current?.focus({ preventScroll: true })
    setNote('')
  }, [state.phase, state.turn])

  async function guess(event: FormEvent) {
    event.preventDefault()
    const field = input.current
    const text = field?.value.trim()
    if (!field || !text) return
    field.value = ''
    try {
      const verdict = await client.ask({ type: 'guess', text })
      if (verdict) return setNote(NOTES[verdict] ?? '')
      setNote('Not so fast!')
    } catch {
      setNote('Couldn’t send your guess.')
    }
    if (!field.value) field.value = text
  }

  let placeholder = 'Type your guess'
  if (hasSecret(view, state)) placeholder = 'Talk to those who know it'
  if (state.phase !== 'drawing') placeholder = 'Say something'
  return (
    <form className="relative flex w-full gap-2" onSubmit={guess}>
      <AnimatePresence>
        {note && state.phase === 'drawing' && (
          <m.p
            role="status"
            initial={{ opacity: 0, y: 16, scale: 0.9 }}
            animate={{ opacity: 1, y: 0, scale: 1 }}
            exit={{ opacity: 0 }}
            transition={SPRING}
            className="note"
          >
            {note}
          </m.p>
        )}
      </AnimatePresence>
      <Input
        ref={input}
        aria-label={placeholder}
        placeholder={placeholder}
        maxLength={LIMITS.guess}
        autoComplete="off"
        autoCapitalize="off"
        enterKeyHint="send"
        onChange={() => setNote('')}
      />
      <Button size="icon" type="submit" aria-label="Send">
        <ArrowUp aria-hidden />
      </Button>
    </form>
  )
}
