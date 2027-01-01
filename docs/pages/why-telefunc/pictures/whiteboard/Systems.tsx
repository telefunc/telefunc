export { Systems }
export type { Layout }

import React, { type ReactNode } from 'react'
import type { SceneProps } from '../../../../components/Picture/Parts'
import { appear, pulse, returns, translate } from '../../../../components/Picture/motion'
import { glide } from '../../../index/film/time'
import { FunctionSign } from '../Parts'
import { lit, MERGE, MERGED, type System } from './story'

type Point = { x: number; y: number }
type Wire = { d: string; system: System }
type Layout = {
  places: Record<System, Point>
  /** Each wire lights up with one system */
  wires: Wire[]
  /** Where the function comes */
  middle: Point
}

const systems: { name: System; icon: ReactNode }[] = [
  { name: 'API', icon: <path d="M-3.5 -6-9 0-3.5 6M3.5 -6 9 0 3.5 6" /> },
  { name: 'Pointers', icon: <path d="M-6 -7.5 8 -1.2 1.5 1.3-1.4 7.8Z" /> },
  {
    name: 'Sync',
    icon: <path d="M-7.6 -1.5A7.7 7.7 0 0 1 6.6 -4M7.2 -8.4V-3.6H2.4M7.6 1.5A7.7 7.7 0 0 1-6.6 4M-7.2 8.4V3.6H-2.4" />,
  },
  {
    name: 'Voice',
    icon: (
      <path d="M0 -8.5A3 3 0 0 0-3 -5.5V-1.5A3 3 0 0 0 3 -1.5V-5.5A3 3 0 0 0 0 -8.5M-6.6 -2A6.6 6.6 0 0 0 6.6 -2M0 4.6V8.5" />
    ),
  },
  {
    name: 'Redis',
    icon: <path d="M-7.5 -5A7.5 3 0 0 0 7.5 -5A7.5 3 0 0 0-7.5 -5V5A7.5 3 0 0 0 7.5 5V-5M-7.5 0A7.5 3 0 0 0 7.5 0" />,
  },
]

/** Five systems, which become one function */
function Systems({ move, layout }: SceneProps & { layout: Layout }) {
  const { places, wires, middle } = layout
  return (
    <>
      <g fill="none" strokeWidth="1.6" {...move((time) => ({ opacity: connected(time) }))}>
        {wires.map(({ d }) => (
          <path key={d} d={d} stroke="#777981" />
        ))}
        {wires.map(({ d, system }) => (
          <path key={d} d={d} stroke="#f5f5f3" {...move((time) => ({ opacity: lit(system, time) }))} />
        ))}
      </g>
      {systems.map(({ name, icon }) => (
        <OldSystem key={name} move={move} name={name} place={places[name]} middle={middle}>
          {icon}
        </OldSystem>
      ))}
      <g transform={`translate(${middle.x} ${middle.y})`}>
        <g {...move((time) => appear(returns(time, MERGED - 0.1)))}>
          <rect className="pane" x="-80" y="-58" width="160" height="116" rx="20" style={{ stroke: 'var(--brand)' }} />
          <g fill="var(--brand)">
            <FunctionSign size={50} />
          </g>
        </g>
      </g>
    </>
  )
}

function connected(time: number) {
  return glide((time - 0.25) / 0.5) - glide((time - MERGE + 0.1) / 0.45)
}

type OldSystemProps = SceneProps & { name: System; place: Point; middle: Point; children: ReactNode }

/** It goes where the function comes */
function OldSystem({ move, name, place, middle, children }: OldSystemProps) {
  const box = { x: -56, y: -22, width: 112, height: 44, rx: 12 }
  return (
    <g transform={`translate(${place.x} ${place.y})`}>
      <g
        {...move((time) => {
          const merged = glide((time - MERGE) / (MERGED - MERGE + 0.2))
          return {
            opacity: glide((time - 0.25) / 0.5) - glide((time - MERGED + 0.1) / 0.3),
            transform: translate((middle.x - place.x) * merged, (middle.y - place.y) * merged),
          }
        })}
      >
        <rect className="pane" {...box} />
        <rect
          {...box}
          fill="none"
          stroke="#f5f5f3"
          strokeWidth="1.5"
          {...move((time) => ({ opacity: lit(name, time) }))}
        />
        <g {...move((time) => ({ opacity: 1 - glide((time - MERGED + 0.4) / 0.3) }))}>
          <g transform="translate(-34 0)" fill="none" stroke="#c9cacd" strokeWidth="1.7">
            {children}
          </g>
          <text x="-16" y="5" fontSize="14.5">
            {name}
          </text>
        </g>
      </g>
    </g>
  )
}
