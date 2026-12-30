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
type Act = (signal: AbortSignal) => Promise<'end' | void>

type Options = {
  /** Whether the teammate waits until the visitor's mouse rests */
  isPolite?: boolean
}

/** Repeats what the teammate does, while the demo is on screen */
function useTeammate(ref: RefObject<Element | null>, act: Act, onEnd: () => void, { isPolite }: Options = {}) {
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
      await wait(START_PAUSE)
      while (!events.signal.aborted) {
        if (!isPolite || isWatching()) {
          const result = await latest.current.act(events.signal)
          if (result !== 'end') continue
          while (!isWatching()) await wait(500)
          if (!events.signal.aborted) latest.current.onEnd()
        }
        await wait(300)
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
