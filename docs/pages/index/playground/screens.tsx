export { GroceryScreens }
export { RoomScreens }
export { DocumentScreens }
export { StreamScreens }

import React, { useEffect, useId, useRef, useState } from 'react'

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
            <button type="button" className="screen-action" aria-pressed={!isBenOnline} onClick={toggleBen}>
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
              <span className="cursor" data-person={cursor.from} style={{ left: `${cursor.x}%`, top: `${cursor.y}%` }}>
                <CursorArrow />
                <span>{cursor.from}</span>
              </span>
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

function CursorArrow() {
  return (
    <svg viewBox="0 0 16 16" width="16" height="16" aria-hidden="true">
      <path d="M2 1.5 13.5 7 8.3 8.6 6 13.8Z" />
    </svg>
  )
}

function DocumentScreens() {
  const [text, setText] = useState('Dinner on Friday\n\nAda brings the bread.\nBen cooks.')
  const id = useId()
  return (
    <div className="screens">
      {people.map((person) => (
        <Screen key={person} person={person}>
          <label className="sr-only" htmlFor={`${id}-${person}`}>
            The shared note, on {person}’s screen
          </label>
          <textarea
            id={`${id}-${person}`}
            className="note"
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
  'Toast the bread, rub it with garlic, and pile on chopped tomatoes with basil and olive oil. Ten minutes, one pan.'.split(
    ' ',
  )

function StreamScreens() {
  const [counts, setCounts] = useState<PerPerson<number>>({ Ada: 0, Ben: 0 })
  const timers = useRef<Partial<PerPerson<ReturnType<typeof setInterval>>>>({})

  useEffect(() => () => people.forEach((person) => clearInterval(timers.current[person])), [])

  const ask = (person: Person) => {
    clearInterval(timers.current[person])
    let count = 0
    timers.current[person] = setInterval(() => {
      count++
      setCounts((before) => ({ ...before, [person]: count }))
      if (count === dinner.length) clearInterval(timers.current[person])
    }, 90)
  }

  return (
    <div className="screens">
      {people.map((person) => (
        <Screen key={person} person={person}>
          <p className="answer">
            {counts[person] === 0 && <span className="answer-empty">What’s for dinner?</span>}
            {dinner.slice(0, counts[person]).join(' ')}
          </p>
          <button type="button" className="screen-main" onClick={() => ask(person)}>
            Suggest a dinner
          </button>
        </Screen>
      ))}
    </div>
  )
}
