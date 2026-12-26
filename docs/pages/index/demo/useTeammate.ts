export { useTeammate }
export { wait }

import { type RefObject, useEffect, useRef } from 'react'
import { useActive } from '../useActive'

const IDLE_TIME = 6000

/** Repeats what the teammate does, while the demo is on screen and the visitor only watches */
function useTeammate(ref: RefObject<Element | null>, act: () => Promise<void>) {
  const isActive = useActive(ref)
  const latest = useRef(act)
  latest.current = act

  useEffect(() => {
    const element = ref.current
    if (!isActive || !element) return
    let lastTouched = 0
    const touch = () => {
      lastTouched = Date.now()
    }
    const events = new AbortController()
    for (const event of ['pointermove', 'pointerdown', 'keydown']) {
      element.addEventListener(event, touch, { signal: events.signal })
    }
    const play = async () => {
      await wait(1200)
      while (!events.signal.aborted) {
        const isWatching = Date.now() - lastTouched > IDLE_TIME
        if (isWatching) await latest.current()
        else await wait(500)
      }
    }
    play()
    return () => events.abort()
  }, [isActive, ref])
}

function wait(ms: number) {
  return new Promise<void>((resolve) => setTimeout(resolve, ms))
}
