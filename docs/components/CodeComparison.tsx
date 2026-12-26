export { CodeComparison }

import React from 'react'
import './CodeComparison.css'

function CodeComparison({ children }: { children: [React.ReactNode, React.ReactNode] }) {
  const [left, right] = children
  return (
    <div className="code-comparison">
      <div className="code-comparison-side">{left}</div>
      <div className="code-comparison-side">{right}</div>
    </div>
  )
}
