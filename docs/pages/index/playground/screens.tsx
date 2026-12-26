export { GroceryScreens }
export { RoomScreens }
export { DocumentScreens }
export { StreamScreens }

import React, { useEffect, useState } from 'react'
import { Cursor } from '../Cursor'

const people = ['Ada', 'Ben'] as const
type Person = (typeof people)[number]
type PerPerson<T> = Record<Person, T>

const other: PerPerson<Person> = { Ada: 'Ben', Ben: 'Ada' }

function Screen({ person, action, children }: { person: Person; action?: React.ReactNode; children: React.ReactNode }) {
  return (
    <section className="screen" data-person={person} aria-label={`${person}’s screen`}>
      <header className="screen-header">
        <span className="screen-avatar" aria-hidden="true">
          {person[0]}
        </span>
        <span className="screen-name">{person}</span>
        {action}
      </header>
      {children}
    </section>
  )
}

const suggestions = ['Milk', 'Lemons', 'Basil']
const startItems = ['Bread', 'Tomatoes', 'Coffee']

function GroceryScreens({ isLive }: { isLive: boolean }) {
  const [saved, setSaved] = useState(startItems)
  const [seen, setSeen] = useState<PerPerson<string[]>>({ Ada: startItems, Ben: startItems })
  const [isBenOnline, setIsBenOnline] = useState(true)

  const isComplete = saved.length === startItems.length + suggestions.length
  const save = (person: Person, next: string[]) => {
    setSaved(next)
    const isShared = isLive && (person === 'Ben' || isBenOnline)
    setSeen((before) => {
      if (isShared) return { Ada: next, Ben: next }
      return { ...before, [person]: next }
    })
  }
  const addOrStartOver = (person: Person) => {
    if (isComplete) return save(person, startItems)
    save(person, [...saved, suggestions[saved.length - startItems.length]])
  }
  const load = (person: Person) => setSeen((before) => ({ ...before, [person]: saved }))
  const toggleBen = () => {
    if (!isBenOnline) load('Ben')
    setIsBenOnline(!isBenOnline)
  }

  return (
    <div className="screens">
      {people.map((person) => {
        const isOnline = person === 'Ada' || isBenOnline
        let action = null
        if (!isLive) {
          action = (
            <button type="button" className="screen-action" onClick={() => load(person)}>
              Reload
            </button>
          )
        }
        if (isLive && person === 'Ben') {
          action = (
            <button type="button" className="screen-action" onClick={toggleBen}>
              {isBenOnline && 'Go offline'}
              {!isBenOnline && 'Reconnect'}
            </button>
          )
        }
        return (
          <Screen key={person} person={person} action={action}>
            <ul className="groceries" data-offline={!isOnline} aria-live="polite">
              {seen[person].map((name, i) => (
                <li key={`${name}-${i}`}>{name}</li>
              ))}
            </ul>
            <button type="button" className="screen-main" disabled={!isOnline} onClick={() => addOrStartOver(person)}>
              {isOnline && !isComplete && 'Add a grocery'}
              {isOnline && isComplete && 'Start over'}
              {!isOnline && 'Offline'}
            </button>
          </Screen>
        )
      })}
    </div>
  )
}

type Cursor = { from: Person; x: number; y: number }

function RoomScreens() {
  const [cursor, setCursor] = useState<Cursor>({ from: 'Ada', x: 62, y: 44 })
  const [waves, setWaves] = useState<PerPerson<number>>({ Ada: 0, Ben: 0 })

  const move = (from: Person) => (e: React.PointerEvent<HTMLElement>) => {
    const { left, top, width, height } = e.currentTarget.getBoundingClientRect()
    setCursor({ from, x: ((e.clientX - left) / width) * 100, y: ((e.clientY - top) / height) * 100 })
  }

  return (
    <div className="screens">
      {people.map((person) => (
        <Screen key={person} person={person}>
          <div className="kitchen" onPointerMove={move(person)}>
            <p>Here now</p>
            <ul>
              {people.map((name) => (
                <li key={name}>
                  {name}
                  {name === person && ' (you)'}
                </li>
              ))}
            </ul>
            {cursor.from !== person && (
              <Cursor person={cursor.from} style={{ left: `${cursor.x}%`, top: `${cursor.y}%` }} />
            )}
            <p className="kitchen-wave" role="status">
              {waves[other[person]] > 0 && <span key={waves[other[person]]}>{other[person]} waves at you</span>}
            </p>
          </div>
          <button
            type="button"
            className="screen-main"
            onClick={() => setWaves((before) => ({ ...before, [person]: before[person] + 1 }))}
          >
            Wave
          </button>
        </Screen>
      ))}
    </div>
  )
}

function DocumentScreens() {
  const [text, setText] = useState('Dinner on Friday\n\nAda brings the bread.\nBen cooks.')
  return (
    <div className="screens">
      {people.map((person) => (
        <Screen key={person} person={person}>
          <textarea
            className="note"
            aria-label={`The shared note, on ${person}’s screen`}
            value={text}
            maxLength={220}
            spellCheck={false}
            onChange={(e) => setText(e.target.value)}
          />
        </Screen>
      ))}
    </div>
  )
}

const dinner =
  'Toast the bread, rub it with garlic, and pile on chopped tomatoes with basil and olive oil. Ten minutes, one pan.'
const words = dinner.split(' ')

function StreamScreens() {
  return (
    <div className="screens">
      {people.map((person) => (
        <StreamScreen key={person} person={person} />
      ))}
    </div>
  )
}

function StreamScreen({ person }: { person: Person }) {
  const [count, setCount] = useState(0)

  useEffect(() => {
    if (count === 0 || count === words.length) return
    const timer = setTimeout(() => setCount(count + 1), 90)
    return () => clearTimeout(timer)
  }, [count])

  return (
    <Screen person={person}>
      <p className="answer">
        {count === 0 && <span className="answer-empty">What’s for dinner?</span>}
        {words.slice(0, count).join(' ')}
      </p>
      <button type="button" className="screen-main" onClick={() => setCount(1)}>
        Suggest a dinner
      </button>
    </Screen>
  )
}
