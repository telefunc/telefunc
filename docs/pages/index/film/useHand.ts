export { useHand }
export type { Actions }

import { type PointerEvent, useEffect, useMemo, useRef, useState } from 'react'
import { Hand } from './hand'
import type { CardId, Person, Scene } from './scene'

/** How long the visitor can stay still before the film goes on, in ms */
const IDLE = 15_000
const IDLE_OUTSIDE = 2500

type Options = { begin: () => { time: number; scenes: Scene[] }; end: () => void }
type Actions = {
  grab(person: Person, id: CardId, event: PointerEvent): void
  move(person: Person, event: PointerEvent): void
  release(): void
  leave(): void
  close(person: Person): void
  write(person: Person, line: number, input: HTMLInputElement): void
  ask(): void
}

/** Gives the app into the visitor's hands when they touch it, and back when they have left */
function useHand({ begin, end }: Options) {
  const hand = useRef<Hand>(undefined)
  const [, setFrame] = useState(0)
  const [isRunning, setIsRunning] = useState(false)
  const used = useRef(0)
  const isInside = useRef(false)
  const latest = useRef({ begin, end })
  latest.current = { begin, end }

  useEffect(() => {
    if (!isRunning) return
    let last = performance.now()
    let frame = requestAnimationFrame(function play(now) {
      let idle = IDLE_OUTSIDE
      if (isInside.current) idle = IDLE
      if (now - used.current > idle) {
        hand.current = undefined
        setIsRunning(false)
        latest.current.end()
        return
      }
      hand.current?.step(Math.min(0.05, (now - last) / 1000))
      last = now
      setFrame(now)
      frame = requestAnimationFrame(play)
    })
    return () => cancelAnimationFrame(frame)
  }, [isRunning])

  const actions = useMemo((): Actions => {
    const take = (event: PointerEvent) => {
      const body = getBody(event)
      if (!hand.current) {
        const { time, scenes } = latest.current.begin()
        hand.current = new Hand(time, body.clientWidth, scenes)
        setIsRunning(true)
      }
      return hand.current
    }
    const use = () => {
      used.current = performance.now()
      return hand.current
    }
    return {
      grab(person, id, event) {
        use()
        getBody(event).setPointerCapture(event.pointerId)
        take(event).grab(person, id, ...getPlace(event))
      },
      move: (person, event) => use()?.move(person, ...getPlace(event)),
      release: () => use()?.release(),
      leave: () => use()?.leave(),
      close: (person) => use()?.closeCard(person),
      write: (person, line, input) => use()?.write(person, line, input.value, input.selectionEnd ?? input.value.length),
      ask: () => use()?.ask(),
    }
  }, [])

  return {
    hand: hand.current,
    actions,
    onPointerEnter: () => {
      isInside.current = true
    },
    onPointerLeave: () => {
      isInside.current = false
      used.current = performance.now()
    },
  }
}

function getBody({ currentTarget }: PointerEvent) {
  return currentTarget.closest('.screen-body') as HTMLElement
}

function getPlace(event: PointerEvent): [x: number, y: number] {
  const { left, top } = getBody(event).getBoundingClientRect()
  return [event.clientX - left, event.clientY - top]
}
