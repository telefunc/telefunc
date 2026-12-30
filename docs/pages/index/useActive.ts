export { useActive }

import { type RefObject, useEffect, useState } from 'react'

/** Whether the element is on screen and may move, so that animations only run when someone sees them */
function useActive(ref: RefObject<Element | null>) {
  const [isActive, setIsActive] = useState(false)
  useEffect(() => {
    if (!ref.current) return
    const motion = matchMedia('(prefers-reduced-motion: reduce)')
    let inView = false
    const update = () => setIsActive(inView && !document.hidden && !motion.matches)
    const observer = new IntersectionObserver(
      ([entry]) => {
        inView = entry.isIntersecting
        update()
      },
      { threshold: 0.35 },
    )
    observer.observe(ref.current)
    motion.addEventListener('change', update)
    document.addEventListener('visibilitychange', update)
    return () => {
      observer.disconnect()
      motion.removeEventListener('change', update)
      document.removeEventListener('visibilitychange', update)
    }
  }, [ref])
  return isActive
}
