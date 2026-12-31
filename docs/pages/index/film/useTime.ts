export { useTime }

import { type RefObject, useEffect, useState } from 'react'
import { useActive } from '../useActive'

type Film = {
  start: number
  /** The moment for those who don't want things to move */
  still: number
  length: number
  isPaused?: boolean
}

/** A film's time in seconds, which only passes while someone sees it. `?film=12.4` shows that moment. */
function useTime(ref: RefObject<HTMLElement | null>, { start, still, length, isPaused = false }: Film) {
  const [time, setTime] = useState(start)
  const isActive = useActive(ref)

  useEffect(() => {
    const moment = new URLSearchParams(location.search).get('film')
    if (moment) return setTime(Number(moment) % length)
    if (matchMedia('(prefers-reduced-motion: reduce)').matches) return setTime(still)
    if (!isActive || isPaused) return
    let last = performance.now()
    let frame = requestAnimationFrame(function play(now) {
      // After a pause of the browser, the film goes on where it was
      const passed = Math.min(0.1, (now - last) / 1000)
      last = now
      setTime((before) => (before + passed) % length)
      frame = requestAnimationFrame(play)
    })
    return () => cancelAnimationFrame(frame)
  }, [still, length, isActive, isPaused])

  return [time, setTime] as const
}
