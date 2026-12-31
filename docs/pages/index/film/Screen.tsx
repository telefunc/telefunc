export { Screen }

import React, { type CSSProperties, type KeyboardEvent } from 'react'
import { CARD_HEIGHT, HEIGHT, places, toLength, toTransform } from './places'
import { type Pointer, type Scene, bars, cards, people } from './scene'
import { clamp, lerp } from './time'
import type { Actions } from './useHand'

/** A card is a bit smaller than its column */
const INSET = 6
const CARD_WIDTH = { w: 1 / 3, x: -40 / 3 - 2 * INSET }
const columns = ['To do', 'Doing', 'Done']

type Props = { scene: Scene; actions: Actions; isCopy?: boolean }

/** The app, as one of the two people sees it. The second one is a copy, which a keyboard and a screen reader skip. */
function Screen({ scene, actions, isCopy = false }: Props) {
  const { viewer, pointers, isInHand } = scene
  return (
    <div className="screen" data-in-hand={isInHand} data-person={people[viewer]} aria-hidden={isCopy && !isInHand}>
      <div className="screen-bar">
        <strong>{people[viewer]}</strong>
      </div>
      <div
        className="screen-body"
        style={{ height: HEIGHT }}
        onPointerMove={(event) => actions.move(viewer, event)}
        onPointerUp={actions.release}
        onPointerCancel={actions.cancel}
        onPointerLeave={actions.leave}
      >
        <Board scene={scene} actions={actions} isCopy={isCopy} />
        <SignUps signUps={scene.signUps} onTouch={actions.touch} />
        <Sheet scene={scene} actions={actions} isCopy={isCopy} />
        {pointers.map((pointer) => (
          <PointerMark key={pointer.person} pointer={pointer} isOwn={pointer.person === viewer} />
        ))}
      </div>
    </div>
  )
}

function Board({ scene, actions, isCopy }: Props) {
  return (
    <>
      {columns.map((name, i) => (
        <div key={name} className="column" style={{ left: `calc(12px + ${i} * (100cqw - 16px) / 3)` }}>
          {name}
        </div>
      ))}
      {cards.map(({ id, title, color }) => {
        const { place, lift, tilt, received } = scene.cards[id]
        const style = {
          transform: `${toTransform(place)} rotate(${tilt.toFixed(2)}deg) scale(${(1 + 0.035 * lift).toFixed(3)})`,
          ['--lift' as string]: lift.toFixed(3),
          ['--received' as string]: received.toFixed(3),
        }
        return (
          <div
            key={id}
            className="card"
            role="button"
            tabIndex={Number(isCopy) * -1}
            data-lifted={lift > 0.05}
            style={style}
            onPointerDown={(event) => actions.grab(scene.viewer, id, event)}
            onKeyDown={(event) => actions.press(scene.viewer, id, event)}
          >
            <Mark color={color} />
            <strong>{title}</strong>
          </div>
        )
      })}
    </>
  )
}

function Mark({ color, style }: { color: string; style?: CSSProperties }) {
  return <i className="mark" style={{ background: color, ...style }} />
}

/** The card grows into its document: one surface, with the title and the mark on it */
function Sheet({ scene, actions, isCopy }: Props) {
  const { viewer, open, lines, isInHand } = scene
  const { id, progress } = open
  if (progress < 0.002) return null
  const { place } = scene.cards[id]
  const card = cards.find((other) => other.id === id)
  const near = 1 - progress
  const text = clamp(progress * 2.2 - 1.2)
  const titleStyle = {
    transform: `translate(${lerp(10, 28, progress)}px, ${lerp(21, 38, progress)}px) scale(${lerp(0.5, 1, progress)})`,
  }
  const closeWithKey = (event: KeyboardEvent) => {
    if (event.key === 'Escape') actions.close(viewer, event)
  }
  return (
    <div
      className="sheet"
      onClick={(event) => actions.edit(viewer, event)}
      onKeyDown={closeWithKey}
      style={{
        left: toLength(place.w * near, (place.x + INSET) * near),
        top: place.y * near,
        width: toLength(lerp(CARD_WIDTH.w, 1, progress), CARD_WIDTH.x * near),
        height: lerp(CARD_HEIGHT, HEIGHT, progress),
        borderRadius: `${7 * near}px ${7 * near}px 14px 14px`,
        // Above the board only on its way
        ['--lift' as string]: (4 * progress * near).toFixed(3),
      }}
    >
      <button
        type="button"
        className="sheet-back"
        tabIndex={Number(isCopy) * -1}
        style={{ opacity: text }}
        onClick={(event) => actions.close(viewer, event)}
      >
        Board
      </button>
      <strong style={titleStyle}>{card?.title}</strong>
      <Mark
        color={card?.color ?? ''}
        style={{ top: lerp(10, 78, progress), left: lerp(10, 28, progress), width: lerp(22, 40, progress) }}
      />
      <div className="sheet-text" style={{ opacity: text, transform: `translateY(${10 * (1 - text)}px)` }}>
        {lines.map((line, i) => {
          const write = (input: HTMLInputElement) => actions.write(viewer, i, input)
          const isWriting = isInHand && line.caret?.person === viewer
          if (isWriting) return <OwnLine key={id} index={i} text={line.text} onWrite={write} />
          return <Line key={i} index={i} viewer={viewer} line={line} />
        })}
      </div>
      {id === 'notes' && <Ai ai={scene.ai} opacity={text} isCopy={isCopy} onAsk={actions.ask} />}
    </div>
  )
}

function Line({ index, viewer, line }: { index: number; viewer: number; line: Scene['lines'][number] }) {
  const { text, caret } = line
  const style = { top: places.lines[index] }
  if (!caret) return <p style={style}>{text}</p>
  const { person, at, isBlinking, isNamed } = caret
  return (
    <p style={style}>
      {text.slice(0, at)}
      <i className="caret" data-person={people[person]} data-own={person === viewer} data-blinking={isBlinking}>
        <b style={{ opacity: Number(isNamed) }}>{people[person]}</b>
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
      aria-label="Text"
      placeholder="Write here"
      maxLength={36}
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

type AiProps = { ai: Scene['ai']; opacity: number; isCopy?: boolean; onAsk: Actions['ask'] }
/** The button becomes the box that holds the answer */
function Ai({ ai, opacity, isCopy, onAsk }: AiProps) {
  const { isPressed, opened, thinking = 0, words } = ai
  return (
    <button
      type="button"
      className="ai"
      tabIndex={Number(isCopy) * -1}
      data-pressed={isPressed}
      onClick={onAsk}
      style={{
        opacity,
        width: toLength(opened, lerp(158, -56, opened)),
        height: lerp(36, 108, opened),
        ['--opened' as string]: clamp(opened * 2.4).toFixed(3),
      }}
    >
      <span className="ai-ask" style={{ opacity: clamp((1 - opened) * 2.4 - 1.4) }}>
        Summarize with AI
      </span>
      <span className="ai-label" style={{ opacity: clamp(opened * 2 - 1) }}>
        AI summary
      </span>
      <span className="ai-dots" data-visible={thinking > 0}>
        {[0, 1, 2].map((i) => {
          const hop = Math.max(0, Math.sin(7 * (thinking - 0.13 * i)))
          return <i key={i} style={{ opacity: 0.35 + 0.65 * hop, transform: `translateY(${-3 * hop}px)` }} />
        })}
      </span>
      <span className="ai-answer">
        {words.map(({ text, shown }, i) => (
          <span key={i} style={{ opacity: shown, filter: `blur(${(4 * (1 - shown)).toFixed(1)}px)` }}>
            {text}{' '}
          </span>
        ))}
      </span>
    </button>
  )
}

/** A line under the board that grows into a chart */
function SignUps({ signUps, onTouch }: { signUps: Scene['signUps']; onTouch: Actions['touch'] }) {
  const { count, fade, bump, today, opened } = signUps
  const scale = lerp(0.3, 1, opened) * (1 + lerp(0.2, 0.05, opened) * bump)
  // Down first, and then to the left: it doesn't cross its label
  const x = lerp(122, 22, opened ** 3)
  const y = lerp(11, 42, opened ** 0.5)
  return (
    <div className="sign-ups" style={{ height: lerp(46, HEIGHT - 24, opened) }} onPointerDown={onTouch}>
      <span style={{ transform: `translate(${lerp(14, 24, opened)}px, ${lerp(13, 20, opened)}px)` }}>
        Sign-ups today
      </span>
      <strong
        style={{
          opacity: fade,
          transform: `translate(${x}px, ${y}px) scale(${scale})`,
          ['--bump' as string]: bump.toFixed(3),
        }}
      >
        {count}
      </strong>
      <div
        className="bars"
        style={{
          left: toLength(lerp(0.66, 0, opened), lerp(0, 24, opened)),
          right: lerp(14, 24, opened),
          height: lerp(24, 160, opened),
          bottom: lerp(11, 22, opened),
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
      style={{ transform: toTransform(place), opacity, ['--x' as string]: toLength(place.w, place.x) }}
    >
      <svg width="18" height="20" viewBox="0 0 18 20" style={{ scale: String(1 - 0.14 * Number(isDown)) }}>
        <path d="M2 1.8 15.6 9.4 9.3 11 6.4 17.2Z" />
      </svg>
      <span>{people[person]}</span>
    </div>
  )
}
