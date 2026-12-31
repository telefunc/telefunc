export { Header }

import { cn } from 'cn'
import * as m from 'motion/react-m'
import { useEffect, useState } from 'react'
import type { GameState } from '../shared'
import type { GameClient, View } from './GameClient'
import { SPRING } from './motion'
import { knownWord, whatHappens } from './wording'

type Props = { client: GameClient; view: View; state: GameState }

/** What it's about right now: the seconds left, and the word. */
function Header({ client, view, state }: Props) {
  const word = knownWord(view, state)
  return (
    <header className="header">
      {state.phase !== 'paused' && <Seconds key={state.phase + state.turn} client={client} state={state} />}
      <div className="@container col-start-2 md:text-center">
        <h1 className={cn('truncate font-medium', word === '' && 'text-lg font-bold lg:text-2xl')}>
          {whatHappens(view, state)}
        </h1>
        {word !== '' && <Word word={word} />}
      </div>
      <p className="text-right text-xs leading-tight md:text-sm">
        Round <br />
        <b>
          {state.round} of {state.rounds}
        </b>
      </p>
    </header>
  )
}

/** The word, or a line for each letter that is still hidden. As large as the space allows. */
function Word({ word }: { word: string }) {
  const hidden = [...word].filter((letter) => letter === '_').length
  let label = word
  if (hidden > 0) label = `${word.length} letters: ${[...word].join(' ').replaceAll('_', 'blank')}`
  return (
    <p className="word" data-known={hidden === 0} style={{ '--letters': word.length }} aria-label={label}>
      {[...word].map((letter, i) => (
        <Letter key={`${i}${letter}`} letter={letter} place={i} />
      ))}
    </p>
  )
}

function Letter({ letter, place }: { letter: string; place: number }) {
  if (letter === '_') return <span className="letter hidden-letter" aria-hidden />
  return (
    <m.span
      className="letter"
      aria-hidden
      initial={{ y: '45%', scale: 0.4, opacity: 0 }}
      animate={{ y: 0, scale: 1, opacity: 1 }}
      transition={{ ...SPRING, delay: place * 0.03 }}
    >
      {letter}
    </m.span>
  )
}

function Seconds({ client, state }: { client: GameClient; state: GameState }) {
  const [left, setLeft] = useState(() => client.timeLeft(state))
  useEffect(() => {
    const interval = setInterval(() => setLeft(client.timeLeft(state)), 200)
    return () => clearInterval(interval)
  }, [client, state])

  const seconds = Math.max(0, Math.ceil(left / 1000))
  const isUrgent = state.phase === 'drawing' && seconds <= 10
  return (
    <div
      role="timer"
      aria-label={`${seconds} seconds left`}
      className={cn('text-4xl font-extrabold tabular-nums md:text-5xl', isUrgent && 'text-urgent')}
    >
      <span key={seconds} className={cn('block', isUrgent && 'beat')}>
        {seconds}
      </span>
    </div>
  )
}
