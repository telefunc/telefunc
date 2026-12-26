export { SignalField }

import React, { useEffect, useRef } from 'react'
import { startField } from './field'

/** The background of the page: the logo's chevrons, which light up where a signal passes */
function SignalField() {
  const ref = useRef<HTMLCanvasElement>(null)
  useEffect(() => {
    if (!ref.current) return
    return startField(ref.current)
  }, [])
  return <canvas ref={ref} className="signal-field" aria-hidden="true" />
}
