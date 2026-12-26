export { CodePanel }
export type { Code }

import React, { forwardRef, type ReactNode } from 'react'

type Code = { file: string; Code: React.ComponentType }
type Props = { title: string; code: Code; children: ReactNode }

/** The code on one side, and below it what that code does */
const CodePanel = forwardRef<HTMLDivElement, Props>(function CodePanel({ title, code, children }, ref) {
  return (
    <div ref={ref} className="code-panel">
      <div className="code-title">
        {title} <span>{code.file}</span>
      </div>
      <code.Code />
      {children}
    </div>
  )
})
