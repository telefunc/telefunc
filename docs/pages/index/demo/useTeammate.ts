export { useTeammate }
export { usePress }
export { wait }
export type { DemoProps }

import { type RefObject, useEffect, useRef, useState } from 'react'
import { useActive } from '../useActive'

const IDLE_TIME = 6000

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

/** Repeats what the teammate does, while the demo is on screen and the visitor only watches */
function useTeammate(ref: RefObject<Element | null>, act: Act, onEnd: () => void) {
  const isActive = useActive(ref)
  const latest = useRef({ act, onEnd })
  latest.current = { act, onEnd }

  useEffect(() => {
    const element = ref.current
    if (!isActive || !element) return
    let lastTouched = 0
    const touch = () => {
      lastTouched = Date.now()
    }
    const isWatching = () => Date.now() - lastTouched > IDLE_TIME
    const events = new AbortController()
    for (const event of ['pointermove', 'pointerdown', 'keydown']) {
      element.addEventListener(event, touch, { signal: events.signal })
    }
    const play = async () => {
      await wait(1200)
      while (!events.signal.aborted) {
        if (isWatching()) {
          const result = await latest.current.act()
          if (result !== 'end') continue
          while (!isWatching()) await wait(500)
          if (!events.signal.aborted) latest.current.onEnd()
        }
        await wait(500)
      }
    }
    play()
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

function wait(ms: number) {
  return new Promise<void>((resolve) => setTimeout(resolve, ms))
}
