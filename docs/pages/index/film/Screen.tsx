export { Screen }

import React, {
  type CSSProperties,
  Fragment,
  type KeyboardEvent,
  type SyntheticEvent,
  memo,
  useEffect,
  useRef,
} from 'react'
import { CARD_HEIGHT, HEIGHT, type Point, toLength, toTransform } from './places'
import { isSame } from './isSame'
import { type CardId, type Caret, type Person, type Pointer, type Scene, bars, cards, people } from './scene'
import { clamp, lerp } from './time'
import type { Actions } from './useHand'

/** A card is a bit smaller than its column */
const INSET = 6
const CARD_WIDTH = { w: 1 / 3, x: -40 / 3 - 2 * INSET }
const columns = ['To do', 'Doing', 'Done']

type Props = { scene: Scene; actions: Actions; isCopy?: boolean }

/** The app, as one of the two people sees it. The second one is a copy, which a keyboard and a screen reader skip. */
const Screen = memo(function Screen({ scene, actions, isCopy = false }: Props) {
  const { viewer, open, text, ai, signUps, pointers, isInHand } = scene
  const own = { viewer, actions, isCopy }
  const isOpen = open.progress >= 0.002
  return (
    <div className="screen" data-person={people[viewer]} aria-hidden={isCopy}>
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
        <div inert={isOpen}>
          {columns.map((name, i) => (
            <div key={name} className="column" style={{ left: `calc(12px + ${i} * (100cqw - 16px) / 3)` }}>
              {name}
            </div>
          ))}
          {cards.map((card) => (
            <BoardCard key={card.id} card={card} state={scene.cards[card.id]} {...own} />
          ))}
          <SignUps signUps={signUps} onTouch={actions.touch} />
        </div>
        {isOpen && (
          <Sheet open={open} place={scene.cards[open.id].place} text={text} ai={ai} isInHand={isInHand} {...own} />
        )}
        {pointers.map((pointer) => (
          <PointerMark key={pointer.person} pointer={pointer} isOwn={pointer.person === viewer} />
        ))}
      </div>
    </div>
  )
}, isSame)

/** What the parts of a screen need to know about it */
type Own = { viewer: Person; actions: Actions; isCopy: boolean }
type CardProps = Own & { card: (typeof cards)[number]; state: Scene['cards'][CardId] }

const BoardCard = memo(function BoardCard({ card, state, viewer, actions, isCopy }: CardProps) {
  const { id, title, color } = card
  const { place, lift, tilt, received } = state
  const style = {
    transform: `${toTransform(place)} rotate(${tilt.toFixed(2)}deg) scale(${(1 + 0.035 * lift).toFixed(3)})`,
    ['--lift' as string]: lift.toFixed(3),
    ['--received' as string]: received.toFixed(3),
  }
  return (
    <div
      className="card"
      data-card={id}
      role="button"
      tabIndex={Number(isCopy) * -1}
      data-lifted={lift > 0.05}
      style={style}
      onPointerDown={(event) => actions.grab(viewer, id, event)}
      onKeyDown={(event) => actions.press(viewer, id, event)}
    >
      <Mark color={color} />
      <strong>{title}</strong>
    </div>
  )
}, isSame)

function Mark({ color, style }: { color: string; style?: CSSProperties }) {
  return <i className="mark" style={{ background: color, ...style }} />
}

type SheetProps = Own & Pick<Scene, 'open' | 'text' | 'ai' | 'isInHand'> & { place: Point }

/** The card grows into its document: one surface, with the title and the mark on it */
const Sheet = memo(function Sheet({ open, place, text, ai, isInHand, ...own }: SheetProps) {
  const { viewer, actions, isCopy } = own
  const { id, progress } = open
  const returnTo = useRef<HTMLElement | null>(null)
  useEffect(() => {
    // The card can take focus once the sheet is gone.
    return () => returnTo.current?.focus({ preventScroll: true })
  }, [])
  const card = cards.find((other) => other.id === id)
  const near = 1 - progress
  const opacity = clamp(progress * 2.2 - 1.2)
  // On the card it's above the title and in the document below it: it changes sides while it can't be seen
  const markStyle = {
    opacity: clamp(1 - 7 * progress) + clamp(5 * progress - 4),
    top: lerp(10, 78, progress),
    left: lerp(10, 28, progress),
    width: lerp(22, 40, progress),
  }
  const titleStyle = {
    transform: `translate(${lerp(10, 28, progress)}px, ${lerp(21, 38, progress)}px) scale(${lerp(0.5, 1, progress)})`,
  }
  const closeWithKey = (event: KeyboardEvent) => {
    if (event.key !== 'Escape') return
    actions.close(viewer, event)
    const body = event.currentTarget.closest('.screen-body')
    returnTo.current = body?.querySelector<HTMLElement>(`[data-card=${id}]`) ?? null
  }
  return (
    <div
      className="sheet"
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
        style={{ opacity }}
        onClick={(event) => actions.close(viewer, event)}
      >
        Board
      </button>
      <strong style={titleStyle}>{card?.title}</strong>
      <Mark color={card?.color ?? ''} style={markStyle} />
      <Note key={id} text={text} isInHand={isInHand} opacity={opacity} {...own} />
      {id === 'notes' && <Ai ai={ai} opacity={opacity} isCopy={isCopy} onAsk={actions.ask} />}
    </div>
  )
}, isSame)

type NoteProps = Own & Pick<Scene, 'text' | 'isInHand'> & { opacity: number }

/** A text field, and over the same letters what the other person writes and selects */
const Note = memo(function Note({ text, isInHand, opacity, viewer, actions, isCopy }: NoteProps) {
  const { value, carets, scroll } = text
  const ref = useRef<HTMLTextAreaElement>(null)
  const written = useRef<string>(undefined)
  const isWriter = isInHand && carets[0]?.person === viewer

  useEffect(() => {
    const field = ref.current
    if (!field || field.value === value) return
    // What the visitor writes is ahead of the film. Set again, it would also lose their caret and what they can undo.
    if (field.matches(':focus') && field.value === written.current) return
    field.value = value
  }, [value])
  useEffect(() => {
    const field = ref.current
    if (!field || !isWriter || field.matches(':focus') || !matchMedia('(hover: hover)').matches) return
    field.focus({ preventScroll: true })
    field.setSelectionRange(field.value.length, field.value.length)
    field.scrollTop = field.scrollHeight
  }, [isWriter])
  useEffect(() => {
    if (ref.current && !isWriter) ref.current.scrollTop = scroll
  }, [isWriter, scroll])

  const write = ({ currentTarget }: SyntheticEvent<HTMLTextAreaElement>) => {
    written.current = currentTarget.value
    actions.write(viewer, currentTarget.value)
  }
  // On their own screen, a visitor has the browser's caret
  let shown = carets
  if (isWriter) shown = []
  return (
    <div className="note" style={{ opacity, transform: `translateY(${10 * (1 - opacity)}px)` }}>
      <NoteText value={value} carets={shown} scroll={scroll} viewer={viewer} />
      <textarea
        ref={ref}
        aria-label="Text"
        tabIndex={Number(isCopy) * -1}
        spellCheck={false}
        defaultValue={value}
        onPointerDown={actions.touch}
        onFocus={(event) => actions.focus(viewer, event)}
        onInput={write}
      />
    </div>
  )
}, isSame)

function NoteText({ value, carets, scroll, viewer }: Scene['text'] & { viewer: Person }) {
  const ends = carets.flatMap(({ start, end }) => [start, end, getLineEnd(value, end)])
  const cuts = [...new Set([0, ...ends, value.length])].sort((a, b) => a - b)
  return (
    <div className="note-text" aria-hidden="true" style={{ transform: `translateY(${-scroll}px)` }}>
      {cuts.map((from, i) => {
        const part = value.slice(from, cuts[i + 1] ?? from)
        const owner = carets.find(({ start, end }) => from >= Math.min(start, end) && from < Math.max(start, end))
        return (
          <Fragment key={i}>
            {carets.map((caret) => (
              <Fragment key={caret.person}>
                {caret.end === from && <CaretMark caret={caret} viewer={viewer} />}
                {getLineEnd(value, caret.end) === from && caret.person !== viewer && <CaretName caret={caret} />}
              </Fragment>
            ))}
            {owner && (
              <mark data-person={people[owner.person]} data-own={owner.person === viewer}>
                {part}
              </mark>
            )}
            {!owner && part}
          </Fragment>
        )
      })}
      {/* The last line is there, also when it's empty */}
      {'\u200b'}
    </div>
  )
}

function getLineEnd(text: string, from: number) {
  const end = text.indexOf('\n', from)
  if (end === -1) return text.length
  return end
}

function CaretMark({ caret, viewer }: { caret: Caret; viewer: Person }) {
  const { person, isBlinking } = caret
  return <i className="caret" data-person={people[person]} data-own={person === viewer} data-blinking={isBlinking} />
}

/** At the end of the line, where it never covers a letter */
function CaretName({ caret: { person, isNamed } }: { caret: Caret }) {
  return (
    <i className="caret-name" data-person={people[person]} style={{ opacity: Number(isNamed) }}>
      <b>{people[person]}</b>
    </i>
  )
}

type AiProps = { ai: Scene['ai']; opacity: number; isCopy?: boolean; onAsk: Actions['ask'] }
/** The button becomes the box that holds the answer */
const Ai = memo(function Ai({ ai, opacity, isCopy, onAsk }: AiProps) {
  const { isPressed, opened, thinking = 0, words } = ai
  const ask = clamp((1 - opened) * 2.4 - 1.4)
  const label = clamp(opened * 2 - 1)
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
      <span className="ai-ask" aria-hidden={ask === 0} style={{ opacity: ask }}>
        Summarize with AI
      </span>
      <span className="ai-label" aria-hidden={label === 0} style={{ opacity: label }}>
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
          <span
            key={i}
            aria-hidden={shown === 0}
            style={{ opacity: shown, filter: `blur(${(4 * (1 - shown)).toFixed(1)}px)` }}
          >
            {text}{' '}
          </span>
        ))}
      </span>
    </button>
  )
}, isSame)

type SignUpsProps = { signUps: Scene['signUps']; onTouch: Actions['touch'] }

/** A line under the board that grows into a chart */
const SignUps = memo(function SignUps({ signUps, onTouch }: SignUpsProps) {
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
}, isSame)

type PointerProps = { pointer: Pointer; isOwn: boolean }

const PointerMark = memo(function PointerMark({ pointer, isOwn }: PointerProps) {
  const { person, place, isDown, isNamed, opacity } = pointer
  const nameStyle = {
    opacity: Number(isNamed),
    top: Math.min(17, HEIGHT - 24 - place.y),
    ['--x' as string]: toLength(place.w, place.x),
  }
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
      {isOwn === false && <span style={nameStyle}>{people[person]}</span>}
    </div>
  )
}, isSame)
