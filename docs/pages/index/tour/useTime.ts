export { useTime }

import { type RefObject, useEffect, useState } from 'react'
import { useReducedMotion } from '../../../components/Picture/play'

type Film = {
  start: number
  /** The moment for those who don't want things to move */
  still: number
  length: number
}

/** A film's time in seconds, which only passes while someone sees it. */
function useTime(ref: RefObject<HTMLElement | null>, { start, still, length }: Film) {
  const [time, setTime] = useState(start)
  const [isPaused, setIsPaused] = useState(false)
  const reducedMotion = useReducedMotion()
  const isInView = useInView(ref)

  useEffect(() => {
    if (reducedMotion === undefined) return
    if (reducedMotion) setTime(still)
    setIsPaused(reducedMotion)
  }, [still, reducedMotion])

  useEffect(() => {
    if (!isInView || isPaused) return
    let last = performance.now()
    let frame = requestAnimationFrame(function play(now) {
      // After a pause of the browser, the film goes on where it was. The first frame may have begun before `last`.
      const passed = Math.min(0.1, Math.max(0, (now - last) / 1000))
      last = now
      setTime((before) => (before + passed) % length)
      frame = requestAnimationFrame(play)
    })
    return () => cancelAnimationFrame(frame)
  }, [length, isInView, isPaused])

  return { time, setTime, isPaused, toggle: () => setIsPaused(!isPaused) }
}

function useInView(ref: RefObject<Element | null>) {
  const [isInView, setIsInView] = useState(false)
  useEffect(() => {
    if (!ref.current) return
    const observer = new IntersectionObserver(([entry]) => setIsInView(entry.isIntersecting))
    observer.observe(ref.current)
    return () => observer.disconnect()
  }, [ref])
  return isInView
}
