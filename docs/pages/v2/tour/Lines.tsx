export { Lines }
export type { Line }

import React from 'react'
import { clamp, spring } from '../../index/film/time'
import { glow } from './motion'

/** What your server has from `at` on, in seconds. A text that someone writes or says is complete at `to`. */
type Line = { name: string; text: string; note?: string; at: number; to?: number }

/** So many have room, and each is so high */
const SHOWN = 3
const HEIGHT = 50

/** The newest line comes in below the others, which move up for it */
function Lines({ lines, time }: { lines: Line[]; time: number }) {
  const above = lines.slice(SHOWN).reduce((sum, { at }) => sum + spring(time - at, 14), 0)
  return (
    <div className="tour-result tour-lines" aria-hidden="true">
      <div style={{ transform: `translateY(${-HEIGHT * above}px)` }}>
        {lines.map(({ name, text, note, at, to = at }, i) => (
          <p key={i} style={{ opacity: spring(time - at, 15) }}>
            <i style={{ opacity: glow(time, at, Math.max(to, at + 0.4)) }} />
            <b>{name}</b>
            <span>{text.slice(0, getWritten(text, time, at, to))}</span>
            {note}
          </p>
        ))}
      </div>
    </div>
  )
}

function getWritten(text: string, time: number, at: number, to: number) {
  if (time >= to) return text.length
  return Math.ceil(text.length * clamp((time - at) / (to - at)))
}
