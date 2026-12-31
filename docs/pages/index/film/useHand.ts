export { useHand }
export type { Actions }

import {
  type KeyboardEvent,
  type MouseEvent,
  type PointerEvent,
  type SyntheticEvent,
  useEffect,
  useMemo,
  useRef,
  useState,
} from 'react'
import { Hand } from './hand'
import type { CardId, Person, Scene } from './scene'

/** How long the visitor can stay still before the film goes on, in ms */
const IDLE = 45_000
const IDLE_OUTSIDE = 2500
/** How long everything takes to go back to its place, in ms */
const SETTLE = 900

/** The text of the film that the visitor writes in */
function getField() {
  return document.querySelector<HTMLTextAreaElement>('.film textarea:focus')
}

/** From where they started to where they are */
function getSelection({ selectionStart, selectionEnd, selectionDirection }: HTMLTextAreaElement): [number, number] {
  if (selectionDirection === 'backward') return [selectionEnd, selectionStart]
  return [selectionStart, selectionEnd]
}

/** Columns and rows */
const ways: Record<string, [number, number]> = {
  ArrowLeft: [-1, 0],
  ArrowRight: [1, 0],
  ArrowUp: [0, -1],
  ArrowDown: [0, 1],
}

type Options = { begin: () => { time: number; scenes: Scene[] }; end: (time: number) => void }
type Actions = {
  grab(person: Person, id: CardId, event: PointerEvent): void
  move(person: Person, event: PointerEvent): void
  release(): void
  cancel(): void
  touch(event: SyntheticEvent): void
  leave(): void
  close(person: Person, event: SyntheticEvent): void
  focus(person: Person, event: SyntheticEvent): void
  write(person: Person, text: string): void
  ask(event: MouseEvent): void
  press(person: Person, id: CardId, event: KeyboardEvent): void
}

/** Gives the app into the visitor's hands when they touch it, and back when they have left */
function useHand({ begin, end }: Options) {
  const hand = useRef<Hand>(undefined)
  const [, setFrame] = useState(0)
  const [isRunning, setIsRunning] = useState(false)
  const used = useRef(0)
  const isInside = useRef(false)
  const board = useRef<HTMLElement>(undefined)
  /** Whose text field has the focus */
  const writer = useRef<Person>(0)
  /** The film's time, until the visitor has done something */
  const startedAt = useRef<number>(undefined)
  const latest = useRef({ begin, end })
  latest.current = { begin, end }

  useEffect(() => {
    if (!isRunning) return
    const isStill = matchMedia('(prefers-reduced-motion: reduce)').matches
    let last = performance.now()
    let frame = requestAnimationFrame(function play(now) {
      let idle = IDLE_OUTSIDE
      if (isInside.current) idle = IDLE
      const left = now - used.current - idle
      if (left > SETTLE) {
        hand.current = undefined
        setIsRunning(false)
        latest.current.end(0)
        return
      }
      if (hand.current && board.current) {
        if (left > 0) hand.current.reset()
        if (left > 0 && document.activeElement instanceof HTMLTextAreaElement) document.activeElement.blur()
        // Without motion, everything is at its place at once
        let passed = Math.min(0.05, (now - last) / 1000)
        if (isStill) passed = 1
        const field = getField()
        if (field) hand.current.select(writer.current, ...getSelection(field), field.scrollTop)
        hand.current.resize(board.current.clientWidth)
        hand.current.step(passed)
      }
      last = now
      setFrame(now)
      frame = requestAnimationFrame(play)
    })
    return () => cancelAnimationFrame(frame)
  }, [isRunning])

  const actions = useMemo((): Actions => {
    const take = (event: SyntheticEvent) => {
      used.current = performance.now()
      if (!hand.current) {
        const { time, scenes } = latest.current.begin()
        startedAt.current = time
        board.current = getBody(event)
        hand.current = new Hand(time, board.current.clientWidth, scenes)
        setIsRunning(true)
      }
      return hand.current
    }
    const use = () => {
      used.current = performance.now()
      startedAt.current = undefined
      return hand.current
    }
    return {
      grab(person, id, event) {
        if (event.button !== 0) return
        getBody(event).setPointerCapture(event.pointerId)
        take(event).grab(person, id, ...getPlace(event))
      },
      move(person, event) {
        used.current = performance.now()
        hand.current?.move(person, ...getPlace(event))
      },
      release: () => use()?.release(),
      cancel() {
        hand.current?.cancel()
        // The visitor scrolls the page: the film goes on where it was
        if (startedAt.current === undefined) return
        hand.current = undefined
        setIsRunning(false)
        latest.current.end(startedAt.current)
      },
      touch: (event) => void take(event),
      leave: () => use()?.leave(),
      close: (person, event) => take(event).closeCard(person),
      focus(person, event) {
        writer.current = person
        take(event)
      },
      write: (person, text) => use()?.write(person, text),
      ask: (event) => take(event).ask(),
      press(person, id, event) {
        if (event.key === 'Escape') use()?.cancel()
        if (event.key === 'Enter') take(event).openCard(person, id)
        const way = ways[event.key]
        if (way) take(event).push(person, id, ...way)
        if (way || event.key === 'Enter') event.preventDefault()
      },
    }
  }, [])

  return {
    hand: hand.current,
    actions,
    onPointerEnter: () => {
      isInside.current = true
    },
    onPointerLeave: ({ pointerType }: PointerEvent) => {
      // A finger leaves with each tap
      isInside.current = pointerType !== 'mouse'
      used.current = performance.now()
    },
  }
}

function getBody({ currentTarget }: SyntheticEvent) {
  return (currentTarget as Element).closest('.screen-body') as HTMLElement
}

function getPlace(event: MouseEvent): [x: number, y: number] {
  const body = getBody(event)
  const { left, top, width } = body.getBoundingClientRect()
  // The screens are smaller on a phone
  const scale = width / body.offsetWidth
  return [(event.clientX - left) / scale, (event.clientY - top) / scale]
}
