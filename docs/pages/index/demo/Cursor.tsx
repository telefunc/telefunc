export { Cursor }

import React from 'react'

const labels: Record<string, string> = { you: 'You', teammate: 'Teammate', client: 'Client' }

function Cursor({ person, position }: { person: string; position: { x: number; y: number; isScripted: boolean } }) {
  const style = { '--x': position.x, '--y': position.y } as React.CSSProperties
  return (
    <span
      className="cursor"
      data-person={person}
      data-scripted={position.isScripted}
      data-flipped={position.x > 0.72}
      style={style}
      aria-hidden="true"
    >
      <svg viewBox="0 0 18 18" width="18" height="18">
        <path d="M2 1.6 15.6 7.4 9.7 9.5 7.2 15.6Z" />
      </svg>
      {labels[person] && <span>{labels[person]}</span>}
    </span>
  )
}
