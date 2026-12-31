export { useArrows }

import { type RefObject, useContext, useEffect, useRef } from 'react'
import { FieldContext } from './Background'
import type { FieldPicture } from './field'
import type { Signal } from './picture'

/** Between the two screens of a picture, the page's arrows light up where a change travels. */
function useArrows(ref: RefObject<HTMLElement | null>, time: number, signals: Signal[]) {
  const field = useContext(FieldContext)
  const latest = useRef({ time, signals })
  latest.current = { time, signals }
  const added = useRef<FieldPicture>(undefined)
  useEffect(() => {
    if (!ref.current || !field) return
    added.current = field.add(ref.current, () => latest.current)
    return () => added.current?.remove()
  }, [ref, field])
  useEffect(() => added.current?.draw(), [time])
}
