export { Results }

import React, { type ReactNode } from 'react'
import { bars } from '../../index/features/voice'
import { clamp, glide, spring, typed } from '../../index/film/time'
import { TRAVEL, line, members, messages, speech, tasks, title, upload, words } from './examples'

type Side = 'browser' | 'server'
type View = { side: Side; time: number }

const results: Record<string, (view: View) => ReactNode> = {
  'Live queries': Tasks,
  Rooms: Chat,
  Documents: Note,
  Streams: Answer,
  Channels: Call,
  Files: Upload,
}

/** What comes out of an example on one of its two sides */
function Results({ name, side, time }: View & { name: string }) {
  const Result = results[name]
  return (
    <div className="how-result" data-side={side} aria-hidden={side === 'server'}>
      <Result side={side} time={time} />
    </div>
  )
}

function Tasks({ side, time }: View) {
  return (
    <ul className="how-tasks">
      {tasks.map(({ title, added, done, at }, i) => {
        let start = at + TRAVEL
        if (side === 'server') start = added
        return (
          <li key={title} style={enter(time - start)}>
            {side === 'server' && (
              <>
                <i style={{ opacity: glow(time, at - 0.45, at) }} />
                <span>{i + 1}</span>
              </>
            )}
            {side === 'browser' && <span data-done={done} />}
            {title}
          </li>
        )
      })}
    </ul>
  )
}

function Chat({ side, time }: View) {
  if (side === 'server') {
    return (
      <div className="how-room">
        {members.names.map((person, i) => {
          const message = messages.find(({ from }) => from === person)
          return (
            <div key={person} style={enter(time - 1 - i * 0.08)}>
              {message && <span style={enter(time - message.at - getDelay(message.from, side))}>{message.text}</span>}
              {getServerName(person)}
              <Avatar person={person} />
            </div>
          )
        })}
      </div>
    )
  }
  return (
    <div>
      <div className="how-members">
        {members.names.map((person, i) => (
          <span key={person} style={enter(time - members.at - TRAVEL - i * 0.07)}>
            <Avatar person={person} />
            {person}
          </span>
        ))}
      </div>
      {messages.map((message) => (
        <div className="how-message" key={message.from} style={enter(time - message.at - getDelay(message.from, side))}>
          <Avatar person={message.from} />
          <span>{message.text}</span>
        </div>
      ))}
    </div>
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

function Avatar({ person }: { person: string }) {
  return (
    <b className="how-avatar" data-person={person} aria-hidden="true">
      {getServerName(person)[0]}
    </b>
  )
}

function Note({ side, time }: View) {
  const yours = time - getDelay('You', side)
  const mias = time - getDelay('Mia', side)
  const opened = spring(yours - title.from, 14)
  const isWriting = time > 1.4
  return (
    <div className="tour-note">
      <p className="tour-note-title" style={{ height: 32 * opened, opacity: opened }}>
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
      <div className="how-stream">
        {words.map(({ at, text }) => (
          <span key={text} style={enter(time - at + 0.38)}>
            <i aria-hidden="true" style={{ opacity: glow(time, at - 0.35, at + 0.04) }}>
              {text}
            </i>
            {text}
          </span>
        ))}
      </div>
    )
  }
  return (
    <div className="how-answer">
      <span>What’s new?</span>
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

/** The first sound of `bars` is this much earlier than here */
const SOUND = speech[0].from - 0.6

function Call({ side, time }: View) {
  if (side === 'server') {
    return (
      <div className="tour-talk">
        {speech.map(({ who, text, from, to }) => (
          <p key={who} style={enter(time - from)}>
            <b>{getServerName(who)}</b>
            {text.slice(0, Math.ceil(text.length * clamp((time - from) / (to - from))))}
          </p>
        ))}
      </div>
    )
  }
  const answers = glide((time - speech[1].from - TRAVEL) / 0.3)
  return (
    <svg className="tour-voice" viewBox="-160 -60 320 120" aria-hidden="true">
      {bars.map(({ x, height }) => (
        <g key={x} transform={`translate(${x} 0)`}>
          <g style={height(time - SOUND)}>
            <path d="M0 -1V1" vectorEffect="non-scaling-stroke" stroke="#91c6ff" />
            <path d="M0 -1V1" vectorEffect="non-scaling-stroke" stroke="var(--brand)" opacity={answers} />
          </g>
        </g>
      ))}
    </svg>
  )
}

const SIZE = 48

function Upload({ side, time }: View) {
  const sent = clamp((time - upload.from) / (upload.to - upload.from))
  if (side === 'server') {
    return (
      <div className="tour-file" style={enter(time - upload.from)}>
        <p>
          <code>uploads/7f3a91c2</code>
          <span>{Math.round(SIZE * sent)} MB</span>
        </p>
        <div>
          <i style={{ transform: `scaleX(${sent})` }} />
        </div>
      </div>
    )
  }
  return (
    <>
      <ul className="how-tasks" style={enter(time - 0.3)}>
        <li>
          <FileIcon />
          summer.mp4
          <em>{SIZE} MB</em>
        </li>
      </ul>
      <ul className="how-tasks" style={enter(time - upload.saved - TRAVEL)}>
        <li>
          <span data-done="true" />
          Saved summer.mp4
        </li>
      </ul>
    </>
  )
}

function FileIcon() {
  return (
    <svg
      viewBox="0 0 18 18"
      width="18"
      height="18"
      fill="none"
      stroke="currentColor"
      strokeWidth="1.5"
      aria-hidden="true"
    >
      <path d="M4 2.5h6l4 4v9H4zM10 2.5v4h4" strokeLinejoin="round" />
    </svg>
  )
}

function glow(time: number, start: number, end: number) {
  return glide((time - start) / 0.18) - glide((time - end) / 0.42)
}

function enter(time: number) {
  const opacity = spring(time, 15)
  return { opacity, transform: `translateY(${8 * (1 - opacity)}px)` }
}
