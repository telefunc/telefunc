export { useActive }

import { type RefObject, useEffect, useState } from 'react'

/** Whether enough of the element is on the screen, so that things only move when someone sees them */
function useActive(ref: RefObject<Element | null>) {
  const [isActive, setIsActive] = useState(false)
  useEffect(() => {
    const threshold = 0.01
    if (!ref.current) return
    const update = ([entry]: IntersectionObserverEntry[]) => setIsActive(entry.intersectionRatio >= threshold)
    const observer = new IntersectionObserver(update, { threshold })
    observer.observe(ref.current)
    return () => observer.disconnect()
  }, [ref])
  return isActive
}
