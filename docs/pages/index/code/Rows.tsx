export { Rows }

import React, { type ReactNode } from 'react'

const VISIBLE_ROWS = 3

type Props = {
  label: string
  rows: ReactNode[]
  /** The rows from here on came after the page was opened */
  firstNew: number
  live?: 'polite' | 'off'
}

function Rows({ label, rows, firstNew, live = 'off' }: Props) {
  const first = Math.max(0, rows.length - VISIBLE_ROWS)
  return (
    <>
      <p className="code-label">{label}</p>
      <ul className="code-rows" role="log" aria-live={live}>
        {rows.slice(first).map((row, i) => (
          <li key={first + i} data-new={first + i >= firstNew}>
            {row}
          </li>
        ))}
      </ul>
    </>
  )
}
