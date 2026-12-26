export { Cursor }

import React from 'react'
import './Cursor.css'

/** A person's cursor, with their name. */
function Cursor({ person, style }: { person: string; style?: React.CSSProperties }) {
  return (
    <span className="cursor" data-person={person} style={style}>
      <svg viewBox="0 0 16 16" width="16" height="16" aria-hidden="true">
        <path d="M2 1.5 13.5 7 8.3 8.6 6 13.8Z" />
      </svg>
      <span>{person}</span>
    </span>
  )
}
