export { useTime }

import { type RefObject, useEffect, useState } from 'react'
import { useActive } from '../useActive'

declare global {
  interface Window {
    showFilmAt?: (time: number) => void
  }
}

type Film = {
  start: number
  /** The moment for those who don't want things to move */
  still: number
  length: number
  /** While a visitor uses it */
  isHeld?: boolean
}

/** A film's time in seconds, which only passes while someone sees it. `?film=12.4` shows that moment. */
function useTime(ref: RefObject<HTMLElement | null>, { start, still, length, isHeld = false }: Film) {
  const [time, setTime] = useState(start)
  const [isPaused, setIsPaused] = useState(false)
  const isInView = useActive(ref)

  useEffect(() => {
    const moment = new URLSearchParams(location.search).get('film')
    if (moment) {
      // For pictures of the film, one moment after the other
      const others = window.showFilmAt
      window.showFilmAt = (time) => {
        others?.(time)
        setTime(time % length)
      }
      setTime(Number(moment) % length)
      setIsPaused(true)
      return
    }
    if (matchMedia('(prefers-reduced-motion: reduce)').matches) {
      setTime(still)
      setIsPaused(true)
    }
  }, [still, length])

  useEffect(() => {
    if (!isInView || isPaused || isHeld) return
    let last = performance.now()
    let frame = requestAnimationFrame(function play(now) {
      // After a pause of the browser, the film goes on where it was
      const passed = Math.min(0.1, (now - last) / 1000)
      last = now
      setTime((before) => (before + passed) % length)
      frame = requestAnimationFrame(play)
    })
    return () => cancelAnimationFrame(frame)
  }, [length, isInView, isPaused, isHeld])

  return { time, setTime, isPaused, setIsPaused, isInView, toggle: () => setIsPaused(!isPaused) }
}
