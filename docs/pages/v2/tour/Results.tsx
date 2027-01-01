export { Results }

import React, { type CSSProperties, type ReactNode } from 'react'
import { clamp, glide, spring, typed } from '../../index/film/time'
import { Check, File, Microphone, Speaker, Spark } from './icons'
import { TRAVEL, line, members, messages, question, speech, tasks, title, upload, words } from './examples'

type Side = 'browser' | 'server'
type View = { side: Side; time: number }

const results: Record<string, (view: View) => ReactNode> = {
  'Live queries': Tasks,
  Rooms: Chat,
  Documents: Note,
  Streams: Answer,
  Channels: Talk,
  Files: Upload,
}

/** What comes out of an example on one of its two sides: cards in the browser, lines on your server */
function Results({ name, side, time }: View & { name: string }) {
  const Result = results[name]
  return (
    <div className="tour-result" data-side={side} aria-hidden={side === 'server'}>
      <Result side={side} time={time} />
    </div>
  )
}

type RowProps = { icon: ReactNode; label?: string; note?: ReactNode; style: CSSProperties; children?: ReactNode }

function Row({ icon, label, note, style, children }: RowProps) {
  return (
    <div className="tour-row" style={style}>
      {icon}
      {label && <b>{label}</b>}
      {children}
      {note && <em>{note}</em>}
    </div>
  )
}

function Tasks({ side, time }: View) {
  return tasks.map(({ title, added, done, at }, i) => {
    if (side === 'browser') {
      return (
        <Row key={title} icon={<Check isDone={done} />} style={enter(time - at - TRAVEL)}>
          {title}
        </Row>
      )
    }
    return (
      <Row key={title} icon={<small>{i + 1}</small>} style={enter(time - added)}>
        <i className="tour-lit" style={{ opacity: glow(time, at - 0.45, at) }} />
        {title}
      </Row>
    )
  })
}

function Chat({ side, time }: View) {
  if (side === 'server') {
    return members.names.map((person, i) => {
      const message = messages.find(({ from }) => from === person)
      return (
        <Row key={person} {...who(person)} style={enter(time - 1 - i * 0.08)}>
          {message && <span style={enter(time - message.at - getDelay(person, side))}>{message.text}</span>}
        </Row>
      )
    })
  }
  return (
    <>
      <div className="tour-people">
        {members.names.map((person, i) => (
          <span key={person} style={enter(time - members.at - TRAVEL - i * 0.07)}>
            <Avatar person={person} />
            {person}
          </span>
        ))}
      </div>
      {messages.map(({ from, text, at }) => (
        <Row key={from} icon={<Avatar person={from} />} style={enter(time - at - getDelay(from, side))}>
          {text}
        </Row>
      ))}
    </>
  )
}

/** What you do starts in the browser. What the others do comes from the server. */
function getDelay(person: string, side: Side) {
  const isHere = (person === 'You') === (side === 'browser')
  if (isHere) return 0
  return TRAVEL
}

/** Your server knows you by your name */
function getServerName(person: string) {
  if (person === 'You') return 'Ben'
  return person
}

function who(person: string) {
  return { icon: <Avatar person={person} />, label: getServerName(person) }
}

/** `level` is how loud the person is */
function Avatar({ person, icon, level = 0 }: { person: string; icon?: ReactNode; level?: number }) {
  let picture = icon ?? getServerName(person)[0]
  if (person === 'AI' && !icon) picture = <Spark />
  return (
    <span className="tour-avatar" data-person={person} aria-hidden="true">
      <i style={{ transform: `scale(${1 + 0.36 * level})` }} />
      {picture}
    </span>
  )
}

function Note({ side, time }: View) {
  const yours = time - getDelay('You', side)
  const mias = time - getDelay('Mia', side)
  const opened = spring(yours - title.from, 14)
  const isWriting = time > 1.4
  return (
    <div className="tour-page">
      <p className="tour-page-title" style={{ ['--opened' as string]: opened }}>
        {typed(title.text, title.from, title.to, yours)}
        {isWriting && <Caret person="You" name={side === 'server' && 'Ben'} />}
      </p>
      <p>
        {typed(line.text, line.from, line.to, mias)}
        {isWriting && <Caret person="Mia" name="Mia" />}
      </p>
    </div>
  )
}

function Caret({ person, name }: { person: string; name: string | false }) {
  return (
    <i className="tour-caret" data-person={person}>
      {name && <b>{name}</b>}
    </i>
  )
}

function Answer({ side, time }: View) {
  if (side === 'server') {
    return (
      <Row {...who('AI')} style={enter(time - 1.1)}>
        <span className="tour-words">
          {words.map(({ text, at }) => (
            <span key={text} style={enter(time - at + 0.38)}>
              <i style={{ opacity: glow(time, at - 0.35, at + 0.04) }}>{text}</i>
              {text}
            </span>
          ))}
        </span>
      </Row>
    )
  }
  return (
    <div className="tour-page">
      <p className="tour-page-title">{question}</p>
      <p>
        {words.map(({ text, at }) => (
          <span key={text} style={enter(time - at - TRAVEL)}>
            {text}{' '}
          </span>
        ))}
      </p>
    </div>
  )
}

const voices: Record<string, { icon: ReactNode; levels: number[] }> = {
  You: { icon: <Microphone />, levels: speak('Book a table for two') },
  AI: { icon: <Speaker />, levels: speak('Done. Seven o’clock.') },
}

/** How loud each moment of `text` is: quiet between two words, and loudest in the middle of one */
function speak(text: string) {
  const moments = 40
  return Array.from({ length: moments }, (_, i) => {
    const place = (i / moments) * text.length
    const before = text.slice(0, Math.floor(place) + 1)
    const start = before.lastIndexOf(' ') + 1
    const [word] = text.slice(start).split(' ')
    const middle = clamp((place - start) / word.length)
    return 0.12 + 0.88 * Math.sin(Math.PI * middle) * (0.55 + 0.45 * Math.abs(Math.sin(i * 2.4)))
  })
}

function Talk({ side, time }: View) {
  return speech.map(({ person, text, from, to }) => {
    const heard = clamp((time - from - getDelay(person, side)) / (to - from))
    if (side === 'server') {
      return (
        <Row key={person} {...who(person)} style={enter(time - from - getDelay(person, side))}>
          {text.slice(0, Math.ceil(text.length * heard))}
        </Row>
      )
    }
    const { icon, levels } = voices[person]
    const now = heard * levels.length
    let level = 0
    if (heard < 1) level = levels[Math.floor(now)] * Math.min(1, now)
    return (
      <Row
        key={person}
        icon={<Avatar person={person} icon={icon} level={level} />}
        note={`0:0${Math.floor((to - from) * heard)}`}
        style={enter(time - from - getDelay(person, side) + 0.3)}
      >
        <span className="tour-wave" data-person={person}>
          {levels.map((loud, i) => (
            <i
              key={i}
              data-heard={now > i}
              style={{ transform: `scaleY(${(0.1 + loud * spring((now - i) / 10, 9)).toFixed(3)})` }}
            />
          ))}
        </span>
      </Row>
    )
  })
}

const SIZE = 48

function Upload({ side, time }: View) {
  const sent = clamp((time - upload.from) / (upload.to - upload.from))
  const ends = glide((time - upload.saved) / 0.4)
  const progress = <i className="tour-progress" style={{ transform: `scaleX(${sent})`, opacity: 1 - ends }} />
  if (side === 'server') {
    return (
      <Row icon={<File />} note={`${Math.round(SIZE * sent)} MB`} style={enter(time - upload.from)}>
        {progress}
        uploads/7f3a91c2
      </Row>
    )
  }
  return (
    <>
      <Row icon={<File />} note={`${SIZE} MB`} style={enter(time - 0.3)}>
        {progress}
        summer.mp4
      </Row>
      <Row icon={<Check isDone />} style={enter(time - upload.saved - TRAVEL)}>
        Saved summer.mp4
      </Row>
    </>
  )
}

function glow(time: number, start: number, end: number) {
  return glide((time - start) / 0.18) - glide((time - end) / 0.42)
}

function enter(time: number) {
  const opacity = spring(time, 15)
  return { opacity, transform: `translateY(${8 * (1 - opacity)}px)` }
}
