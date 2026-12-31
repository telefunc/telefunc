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
const IDLE = 8000
const IDLE_WRITING = 20_000
const IDLE_OUT_OF_VIEW = 2500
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

type Options = {
  isInView: boolean
  begin: () => { time: number; scenes: Scene[] }
  end: (time: number) => void
}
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
function useHand({ isInView, begin, end }: Options) {
  const hand = useRef<Hand>(undefined)
  const [, setFrame] = useState(0)
  const [isRunning, setIsRunning] = useState(false)
  const used = useRef(0)
  /** When everything is back at its place, once the visitor has left */
  const endsAt = useRef(Infinity)
  const board = useRef<HTMLElement>(undefined)
  /** Whose text field has the focus */
  const writer = useRef<Person>(0)
  /** The film's time, until the visitor has done something */
  const startedAt = useRef<number>(undefined)
  const latest = useRef({ isInView, begin, end })
  latest.current = { isInView, begin, end }

  const letGo = (field = getField()) => {
    endsAt.current = performance.now() + SETTLE
    hand.current?.reset()
    field?.blur()
  }

  useEffect(() => {
    if (!isRunning) return
    const isStill = matchMedia('(prefers-reduced-motion: reduce)').matches
    let last = performance.now()
    let frame = requestAnimationFrame(function play(now) {
      if (now > endsAt.current) {
        hand.current = undefined
        setIsRunning(false)
        latest.current.end(0)
        return
      }
      if (hand.current?.isHolding) used.current = now
      const field = getField()
      let idle = IDLE
      if (field) idle = IDLE_WRITING
      if (!latest.current.isInView) idle = IDLE_OUT_OF_VIEW
      if (now - used.current > idle && endsAt.current === Infinity) letGo(field)
      else if (field) hand.current?.select(writer.current, ...getSelection(field), field.scrollTop)
      if (hand.current && board.current) {
        // Without motion, everything is at its place at once
        let passed = Math.min(0.05, (now - last) / 1000)
        if (isStill) passed = 1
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
      endsAt.current = Infinity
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
        const opens = event.key === 'Enter' || event.key === ' '
        if (opens) take(event).openCard(person, id)
        const way = ways[event.key]
        if (way) take(event).push(person, id, ...way)
        if (way || opens) event.preventDefault()
      },
    }
  }, [])

  return { hand: hand.current, actions, letGo }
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
