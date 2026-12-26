export { Window }

import React, { forwardRef, type ReactNode, useId } from 'react'

const Window = forwardRef<HTMLDivElement, { name: string; children: ReactNode }>(function Window(
  { name, children },
  ref,
) {
  const id = useId()
  return (
    <div ref={ref} className="window" role="group" aria-labelledby={id}>
      <div className="window-bar">
        <span className="window-dots" aria-hidden="true" />
        <span id={id} className="window-title">
          {name}
        </span>
        <span className="window-live">Live</span>
      </div>
      {children}
    </div>
  )
})
