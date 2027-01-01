export { Results }

import React from 'react'
import { type Scene, TRAVEL, enter, glow, joined, members, messages, tasks, words } from './story'

type View = { side: 'browser' | 'server' }

function Results({ scene, side }: View & { scene: Scene }) {
  const { time, name, change } = scene
  return (
    <div className="how-result" data-side={side} aria-hidden={side === 'server'} style={change}>
      {name === 'onLoad' && <Tasks time={time} side={side} />}
      {name === 'onNews' && <Answer time={time} side={side} />}
      {name === 'onChat' && <Chat time={time} side={side} />}
    </div>
  )
}

function Tasks({ time, side }: View & { time: number }) {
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

function Answer({ time, side }: View & { time: number }) {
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

function Chat({ time, side }: View & { time: number }) {
  if (side === 'server') {
    return (
      <div className="how-room">
        {members.map((person, i) => {
          const message = messages.find(({ from }) => from === person)
          return (
            <div key={person} style={enter(time - 1 - i * 0.08)}>
              {message && <span style={enter(time - message.at + 0.55)}>{message.text}</span>}
              {person}
              <Avatar person={person} time={time} />
            </div>
          )
        })}
      </div>
    )
  }
  return (
    <div>
      <div className="how-members">
        {members.map((person, i) => (
          <span key={person} style={enter(time - joined - TRAVEL - i * 0.07)}>
            <Avatar person={person} />
            {person}
          </span>
        ))}
      </div>
      {messages.map(({ text, from, at }) => (
        <div className="how-message" key={from} style={enter(time - at - TRAVEL)}>
          <Avatar person={from} sender />
          <span>{text}</span>
        </div>
      ))}
    </div>
  )
}

function Avatar({ person, time, sender }: { person: string; time?: number; sender?: boolean }) {
  let light = 0
  if (time !== undefined) {
    for (const { from, at } of messages) {
      let start = at + TRAVEL
      if (person === from) start = at - 0.5
      light += glow(time, start, start + 0.25)
    }
  }
  return (
    <b
      className="how-avatar"
      data-person={person}
      role="img"
      aria-hidden={sender !== true}
      aria-label={person}
      style={{ transform: `scale(${1 + light * 0.1})` }}
    >
      <i style={{ opacity: light }} />
      {person[0]}
    </b>
  )
}
