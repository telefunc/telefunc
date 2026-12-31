export { Background, FieldContext }

import React, { type ReactNode, createContext, useEffect, useRef, useState } from 'react'
import { type Field, createField } from './field'
import './background.css'

const FieldContext = createContext<Field | null>(null)

/** The logo's arrows behind the whole page. Its mark is hidden in them, and passes by as the page scrolls. */
function Background({ children }: { children: ReactNode }) {
  const ref = useRef<HTMLCanvasElement>(null)
  const [field] = useState(createField)
  useEffect(() => {
    if (ref.current) return field.start(ref.current)
  }, [field])
  return (
    <FieldContext value={field}>
      <canvas ref={ref} className="background" aria-hidden="true" />
      {children}
    </FieldContext>
  )
}
