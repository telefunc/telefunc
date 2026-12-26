export { Rows }

import React, { type ReactNode } from 'react'

const VISIBLE_ROWS = 3

type Props = {
  label: string
  rows: ReactNode[]
  /** The rows from here on came after the page was opened */
  firstNew: number
  isAnnounced?: boolean
}

function Rows({ label, rows, firstNew, isAnnounced }: Props) {
  const first = Math.max(0, rows.length - VISIBLE_ROWS)
  return (
    <>
      <p className="code-label">{label}</p>
      <ul className="code-rows" role="log" aria-live={getLive(isAnnounced)}>
        {rows.slice(first).map((row, i) => (
          <li key={first + i} data-new={first + i >= firstNew}>
            {row}
          </li>
        ))}
      </ul>
    </>
  )
}

/** Only one side is read out, since both say the same */
function getLive(isAnnounced = false) {
  if (isAnnounced) return 'polite'
  return 'off'
}
