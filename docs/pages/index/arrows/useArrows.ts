export { useArrows }

import { type RefObject, useContext, useEffect, useRef } from 'react'
import { FieldContext } from './Background'
import type { FieldWindow } from './field'
import type { Signal } from './picture'

/** Shows the page's arrows in a dark picture. Between its two screens, they light up where a change travels. */
function useArrows(ref: RefObject<HTMLElement | null>, time: number, signals: Signal[]) {
  const field = useContext(FieldContext)
  const latest = useRef({ time, signals })
  latest.current = { time, signals }
  const opened = useRef<FieldWindow>(undefined)
  useEffect(() => {
    if (!ref.current || !field) return
    opened.current = field.open(ref.current, () => latest.current)
    return () => opened.current?.close()
  }, [ref, field])
  useEffect(() => opened.current?.draw(), [time])
}
