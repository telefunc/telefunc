export { useActive }

import { type RefObject, useEffect, useState } from 'react'

/** Whether this part of the element is on the screen, so that things only move when someone sees them */
function useActive(ref: RefObject<Element | null>, part = 0.35) {
  const [isActive, setIsActive] = useState(false)
  useEffect(() => {
    if (!ref.current) return
    const update = ([entry]: IntersectionObserverEntry[]) => setIsActive(entry.intersectionRatio >= part)
    const observer = new IntersectionObserver(update, { threshold: part })
    observer.observe(ref.current)
    return () => observer.disconnect()
  }, [ref, part])
  return isActive
}
