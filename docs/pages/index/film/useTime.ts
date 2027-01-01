export { useTime }

import { type RefObject, useEffect, useState } from 'react'
import type { MotionPreference } from '../../../components/Picture/play'
import { useActive } from '../useActive'

type Film = MotionPreference & {
  start: number
  /** The moment for those who don't want things to move */
  still: number
  length: number
  /** While a visitor uses it */
  isHeld?: boolean
}

/** A film's time in seconds, which only passes while someone sees it. */
function useTime(ref: RefObject<HTMLElement | null>, { start, still, length, reducedMotion, isHeld = false }: Film) {
  const [time, setTime] = useState(start)
  const [isPaused, setIsPaused] = useState(false)
  const isInView = useActive(ref)

  useEffect(() => {
    if (reducedMotion === undefined) return
    if (reducedMotion) setTime(still)
    setIsPaused(reducedMotion)
  }, [still, reducedMotion])

  useEffect(() => {
    if (!isInView || isPaused || isHeld) return
    let last = performance.now()
    let frame = requestAnimationFrame(function play(now) {
      // After a pause of the browser, the film goes on where it was. The first frame may have begun before `last`.
      const passed = Math.min(0.1, Math.max(0, (now - last) / 1000))
      last = now
      setTime((before) => (before + passed) % length)
      frame = requestAnimationFrame(play)
    })
    return () => cancelAnimationFrame(frame)
  }, [length, isInView, isPaused, isHeld])

  return { time, setTime, isPaused, setIsPaused, isInView, toggle: () => setIsPaused(!isPaused) }
}
