export { Screen }

import React, { type CSSProperties } from 'react'
import { CARD_HEIGHT, HEIGHT, places, toLength, toTransform } from './places'
import { type Pointer, type Scene, answer, bars, cards, people } from './scene'
import { clamp, lerp } from './time'
import type { Actions } from './useHand'

const CARD_WIDTH = { w: 1 / 3, x: -40 / 3 }
const columns = ['To do', 'Doing', 'Done']

type Props = { scene: Scene; actions: Actions }

/** The app, as one of the two people sees it */
function Screen({ scene, actions }: Props) {
  const { viewer, pointers, isInHand } = scene
  return (
    <div className="screen" data-in-hand={isInHand}>
      <div className="screen-bar">
        <i />
        <strong>{people[viewer]}</strong>
        <span>Live</span>
      </div>
      <div
        className="screen-body"
        style={{ height: HEIGHT }}
        onPointerMove={(event) => actions.move(viewer, event)}
        onPointerUp={actions.release}
        onPointerCancel={actions.release}
        onPointerLeave={actions.leave}
      >
        <Board scene={scene} actions={actions} />
        <SignUps signUps={scene.signUps} />
        <Sheet scene={scene} actions={actions} />
        {pointers.map((pointer) => (
          <PointerMark key={pointer.person} pointer={pointer} isOwn={pointer.person === viewer} />
        ))}
      </div>
    </div>
  )
}

function Board({ scene, actions }: Props) {
  return (
    <>
      {columns.map((name, i) => (
        <div key={name} className="column" style={{ left: `calc(12px + ${i} * (100cqw - 16px) / 3)` }}>
          {name}
        </div>
      ))}
      {cards.map(({ id, title, tag }) => {
        const { place, lift, tilt } = scene.cards[id]
        const style = {
          transform: `${toTransform(place)} rotate(${tilt.toFixed(2)}deg) scale(${(1 + 0.035 * lift).toFixed(3)})`,
          ['--lift' as string]: lift.toFixed(3),
        }
        return (
          <div
            key={id}
            className="card"
            data-lifted={lift > 0.05}
            style={style}
            onPointerDown={(event) => actions.grab(scene.viewer, id, event)}
          >
            <strong>{title}</strong>
            <Tag name={tag} />
          </div>
        )
      })}
    </>
  )
}

function Tag({ name, style }: { name: string; style?: CSSProperties }) {
  return (
    <span className="tag" data-tag={name} style={style}>
      {name}
    </span>
  )
}

/** The card grows into its document: one surface, with the title and the tag on it */
function Sheet({ scene, actions }: Props) {
  const { viewer, open, lines, isInHand } = scene
  const { id, progress } = open
  if (progress < 0.002) return null
  const { place } = scene.cards[id]
  const card = cards.find((other) => other.id === id)
  const near = 1 - progress
  const text = clamp(progress * 2.2 - 1.2)
  const titleStyle = {
    transform: `translate(${lerp(10, 28, progress)}px, ${lerp(9, 48, progress)}px) scale(${lerp(0.5, 1, progress)})`,
  }
  return (
    <div
      className="sheet"
      style={{
        left: toLength(place.w * near, place.x * near),
        top: place.y * near,
        width: toLength(lerp(CARD_WIDTH.w, 1, progress), CARD_WIDTH.x * near),
        height: lerp(CARD_HEIGHT, HEIGHT, progress),
        borderRadius: `${7 * near}px ${7 * near}px 14px 14px`,
        // Above the board only on its way
        ['--lift' as string]: (4 * progress * near).toFixed(3),
      }}
    >
      <span className="sheet-back" style={{ opacity: text }} onClick={() => actions.close(viewer)}>
        Board
      </span>
      <strong style={titleStyle}>{card?.title}</strong>
      <Tag name={card?.tag ?? ''} style={{ top: lerp(CARD_HEIGHT - 22, 88, progress), left: lerp(10, 28, progress) }} />
      <div className="sheet-text" style={{ opacity: text, transform: `translateY(${10 * (1 - text)}px)` }}>
        {lines.map((line, i) => {
          const write = (input: HTMLInputElement) => actions.write(viewer, i, input)
          const isWriting = isInHand && line.caret?.person === viewer
          if (isWriting) return <OwnLine key={id} index={i} text={line.text} onWrite={write} />
          return <Line key={i} index={i} viewer={viewer} line={line} />
        })}
      </div>
      {id === 'notes' && <Ai ai={scene.ai} opacity={text} onAsk={actions.ask} />}
    </div>
  )
}

function Line({ index, viewer, line }: { index: number; viewer: number; line: Scene['lines'][number] }) {
  const { text, caret } = line
  const style = { top: places.lines[index] }
  if (!caret) return <p style={style}>{text}</p>
  const { person, at, isBlinking } = caret
  return (
    <p style={style}>
      {text.slice(0, at)}
      <i className="caret" data-person={people[person]} data-own={person === viewer} data-blinking={isBlinking}>
        <b>{people[person]}</b>
      </i>
      {text.slice(at)}
    </p>
  )
}

type OwnLineProps = { index: number; text: string; onWrite: (input: HTMLInputElement) => void }
function OwnLine({ index, text, onWrite }: OwnLineProps) {
  return (
    <input
      ref={focusWithMouse}
      style={{ top: places.lines[index] }}
      defaultValue={text}
      placeholder="Write here"
      maxLength={36}
      tabIndex={-1}
      spellCheck={false}
      onChange={(event) => onWrite(event.target)}
      onSelect={(event) => onWrite(event.currentTarget)}
    />
  )
}

/** On a phone, the keyboard would cover the other screen */
function focusWithMouse(input: HTMLInputElement | null) {
  if (matchMedia('(hover: hover)').matches) input?.focus({ preventScroll: true })
}

/** The button becomes the box that holds the answer */
function Ai({ ai, opacity, onAsk }: { ai: Scene['ai']; opacity: number; onAsk: () => void }) {
  const { isPressed, opened, isThinking, words } = ai
  return (
    <div
      className="ai"
      data-pressed={isPressed}
      onClick={onAsk}
      style={{
        opacity,
        width: toLength(opened, lerp(158, -56, opened)),
        height: lerp(38, 118, opened),
        ['--opened' as string]: clamp(opened * 2.4).toFixed(3),
      }}
    >
      <span className="ai-ask" style={{ opacity: clamp((1 - opened) * 2.4 - 1.4) }}>
        Summarize with AI
      </span>
      <span className="ai-label" style={{ opacity: clamp(opened * 2 - 1) }}>
        AI summary
      </span>
      <span className="ai-dots" data-visible={isThinking}>
        <i />
        <i />
        <i />
      </span>
      <p>
        {answer.map((word, i) => (
          <span key={i} style={{ opacity: words[i], filter: `blur(${(4 * (1 - words[i])).toFixed(1)}px)` }}>
            {word}{' '}
          </span>
        ))}
      </p>
    </div>
  )
}

/** A line under the board that grows into a chart */
function SignUps({ signUps: { count, bump, today, opened } }: { signUps: Scene['signUps'] }) {
  const scale = lerp(0.3, 1 + 0.05 * bump, opened)
  // Down first, and then to the left: it doesn't cross its label
  const x = lerp(122, 22, opened ** 3)
  const y = lerp(11, 44, opened ** 0.5)
  return (
    <div className="sign-ups" style={{ height: lerp(46, HEIGHT - 24, opened) }}>
      <span style={{ transform: `translate(${lerp(14, 24, opened)}px, ${lerp(13, 22, opened)}px)` }}>
        Sign-ups today
      </span>
      <strong style={{ transform: `translate(${x}px, ${y}px) scale(${scale})` }}>{count}</strong>
      <div
        className="bars"
        style={{
          left: toLength(lerp(0.66, 0, opened), lerp(0, 24, opened)),
          right: lerp(14, 24, opened),
          height: lerp(24, 190, opened),
          bottom: lerp(11, 24, opened),
          gap: lerp(2, 8, opened),
        }}
      >
        {bars.map((height, i) => (
          <i key={i} style={{ height: `${100 * height}%` }} />
        ))}
        <i data-today="true" style={{ height: `${100 * today}%` }} />
      </div>
    </div>
  )
}

function PointerMark({ pointer: { person, place, isDown, opacity }, isOwn }: { pointer: Pointer; isOwn: boolean }) {
  return (
    <div
      className="pointer"
      data-person={people[person]}
      data-own={isOwn}
      style={{ transform: toTransform(place), opacity }}
    >
      <svg width="18" height="20" viewBox="0 0 18 20" style={{ scale: String(1 - 0.14 * Number(isDown)) }}>
        <path d="M2 1.8 15.6 9.4 9.3 11 6.4 17.2Z" />
      </svg>
      <span>{people[person]}</span>
    </div>
  )
}
