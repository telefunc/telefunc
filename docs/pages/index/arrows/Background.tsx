export { Background }

import React, { useEffect, useRef } from 'react'
import { startBackground } from './background'
import './background.css'

/** The logo's arrows behind the whole page. Its mark is hidden in them, and passes by as the page scrolls. */
function Background() {
  const ref = useRef<HTMLCanvasElement>(null)
  useEffect(() => {
    if (ref.current) return startBackground(ref.current)
  }, [])
  return <canvas ref={ref} className="background" aria-hidden="true" />
}
