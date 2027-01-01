export { Page, FunctionSign }

import React from 'react'

type Box = { x: number; y: number; width: number; height: number }

/** A page in the browser */
function Page({ x, y, width, height }: Box) {
  return (
    <>
      <rect className="pane" x={x} y={y} width={width} height={height} rx="14" />
      {[0, 1, 2].map((i) => (
        <circle key={i} cx={x + 15 + i * 8} cy={y + 14} r="2.2" fill="#5d6068" />
      ))}
    </>
  )
}

/** The one function: `f()` */
function FunctionSign({ size }: { size: number }) {
  return (
    <text
      y={size * 0.33}
      fontSize={size}
      fontWeight="600"
      textAnchor="middle"
      letterSpacing="-0.06em"
      style={{ fontFamily: 'var(--dp-font-mono)' }}
    >
      f()
    </text>
  )
}
