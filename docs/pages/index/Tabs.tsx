export { Tabs }

import React from 'react'

type Props = { names: string[]; current: string; onChange: (name: string) => void }

function Tabs({ names, current, onChange }: Props) {
  return (
    <div className="tabs">
      {names.map((name) => (
        <button key={name} type="button" aria-pressed={name === current} onClick={() => onChange(name)}>
          {name}
        </button>
      ))}
    </div>
  )
}
