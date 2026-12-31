export { Arrows }

import React, { useEffect, useRef } from 'react'
import { type Field, type Signal, createField } from './field'

/** The logo's arrows, between and around the screens. They light up where a change travels. */
function Arrows({ time, signals }: { time: number; signals: Signal[] }) {
  const ref = useRef<HTMLCanvasElement>(null)
  const field = useRef<Field>(undefined)
  const latest = useRef({ time, signals })
  latest.current = { time, signals }

  useEffect(() => {
    if (!ref.current) return
    field.current = createField(ref.current, () => latest.current)
    return () => field.current?.stop()
  }, [])
  useEffect(() => field.current?.draw(), [time])

  return <canvas ref={ref} className="arrows" aria-hidden="true" />
}
