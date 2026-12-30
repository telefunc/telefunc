export { Tabs }

import React from 'react'

type Props = { names: string[]; current: number; onChange: (index: number) => void }

function Tabs({ names, current, onChange }: Props) {
  return (
    <div className="tabs">
      {names.map((name, index) => (
        <button key={name} type="button" aria-pressed={index === current} onClick={() => onChange(index)}>
          {name}
        </button>
      ))}
    </div>
  )
}
