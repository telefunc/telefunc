export { useActive }

import { type RefObject, useEffect, useState } from 'react'

/** Whether the element is on screen and may move, so that animations only run when someone sees them */
function useActive(ref: RefObject<Element | null>) {
  const [isActive, setIsActive] = useState(false)
  useEffect(() => {
    if (!ref.current) return
    if (matchMedia('(prefers-reduced-motion: reduce)').matches) return
    const observer = new IntersectionObserver(([entry]) => setIsActive(entry.isIntersecting), { threshold: 0.35 })
    observer.observe(ref.current)
    return () => observer.disconnect()
  }, [ref])
  return isActive
}
