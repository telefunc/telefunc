export { useTeammate }
export { usePress }
export { wait }
export type { DemoProps }

import { type RefObject, useEffect, useRef, useState } from 'react'
import { useActive } from '../useActive'

const START_PAUSE = 800
const IDLE_TIME = 2500

type DemoProps = {
  cardId: string
  isTour: boolean
  /** Whether the document takes the focus, which the card had */
  isFocused: boolean
  onOpenCard: (id: string, isKeyboard?: boolean) => void
  /** Called when the teammate has shown everything */
  onEnd: () => void
}
type Act = () => Promise<'end' | void>

type Options = {
  /** Whether the teammate waits while the visitor uses the demo */
  isPolite?: boolean
}

/** Repeats what the teammate does, while the demo is on screen */
function useTeammate(ref: RefObject<HTMLElement | null>, act: Act, onEnd: () => void, { isPolite }: Options = {}) {
  const isActive = useActive(ref)
  const latest = useRef({ act, onEnd })
  latest.current = { act, onEnd }
  const running = useRef(Promise.resolve())

  useEffect(() => {
    const element = ref.current
    if (!isActive || !element) return
    let lastTouched = 0
    const touch = () => {
      lastTouched = Date.now()
    }
    const isWatching = () => Date.now() - lastTouched > IDLE_TIME
    const events = new AbortController()
    // Not every move: the demo also plays while the mouse is over it, and a finger moves to scroll the page
    const onPointerMove = ({ pointerType, buttons }: PointerEvent) => {
      if (pointerType === 'mouse' && buttons > 0) touch()
    }
    element.addEventListener('pointermove', onPointerMove, { signal: events.signal })
    element.addEventListener('click', touch, { signal: events.signal })
    element.addEventListener('keydown', touch, { signal: events.signal })
    const play = async () => {
      // What began before the demo left the screen ends first
      await running.current
      await wait(START_PAUSE)
      while (!events.signal.aborted) {
        if (!isPolite || isWatching()) {
          const result = await latest.current.act()
          if (result !== 'end') continue
          while (!events.signal.aborted && !isWatching()) await wait(500)
          if (!events.signal.aborted) latest.current.onEnd()
          return
        }
        await wait(300)
      }
    }
    running.current = play()
    return () => events.abort()
  }, [isActive, ref])
}

/** Shows the teammate pressing something, before it does what it does */
function usePress() {
  const [isPressed, setIsPressed] = useState(false)
  const press = async () => {
    setIsPressed(true)
    await wait(220)
    setIsPressed(false)
  }
  return { isPressed, press }
}

/** Longer while the browser shows another tab */
async function wait(ms: number) {
  await new Promise((resolve) => setTimeout(resolve, ms))
  while (document.hidden) {
    await new Promise((resolve) => document.addEventListener('visibilitychange', resolve, { once: true }))
  }
}
