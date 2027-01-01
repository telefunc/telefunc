export { FiveParts }
export type { Layout }

import React, { type ReactNode } from 'react'
import type { SceneProps } from '../../../../components/Picture/Parts'
import { appear, pulse, returns, translate } from '../../../../components/Picture/motion'
import { glide } from '../../../index/film/time'
import { FunctionSign } from '../Parts'
import { lit, MERGE, MERGED, type Part } from './story'

type Point = { x: number; y: number }
type Wire = { d: string; part: Part }
type Layout = {
  places: Record<Part, Point>
  /** Each wire lights up with one part */
  wires: Wire[]
  /** Where the function comes */
  middle: Point
}

const parts: { name: Part; icon: ReactNode }[] = [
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
    name: 'Access',
    icon: <path d="M-0.6 0A4 4 0 0 0-8.6 0A4 4 0 0 0-0.6 0H8.6V3.8M4.6 0V3" />,
  },
]

/** Five parts, which become one function */
function FiveParts({ move, layout }: SceneProps & { layout: Layout }) {
  const { places, wires, middle } = layout
  return (
    <>
      <g fill="none" strokeWidth="1.6" {...move((time) => ({ opacity: connected(time) }))}>
        {wires.map(({ d }) => (
          <path key={d} d={d} stroke="#777981" />
        ))}
        {wires.map(({ d, part }) => (
          <path key={d} d={d} stroke="#f5f5f3" {...move((time) => ({ opacity: lit(part, time) }))} />
        ))}
      </g>
      {parts.map(({ name, icon }) => (
        <OldPart key={name} move={move} name={name} place={places[name]} middle={middle}>
          {icon}
        </OldPart>
      ))}
      <g className="function" transform={`translate(${middle.x} ${middle.y})`}>
        <rect
          className="pane"
          x="-80"
          y="-58"
          width="160"
          height="116"
          rx="20"
          vectorEffect="non-scaling-stroke"
          {...move(grown)}
        />
        <g fill="var(--brand)" {...move((time) => appear(returns(time, MERGED - 0.15)))}>
          <FunctionSign size={50} />
        </g>
      </g>
    </>
  )
}

/** It covers the five as they arrive, a little larger than they are, and grows from there */
function grown(time: number) {
  const size = returns(time, MERGED - 0.2)
  return {
    opacity: 1 - glide(time / 0.5) + glide((time - MERGED + 0.3) / 0.16),
    transform: `scale(${0.84 + 0.16 * size}, ${0.56 + 0.44 * size})`,
  }
}

function connected(time: number) {
  return glide((time - 0.25) / 0.5) - glide((time - MERGE + 0.1) / 0.45)
}

type OldPartProps = SceneProps & { name: Part; place: Point; middle: Point; children: ReactNode }

/** It goes where the function comes */
function OldPart({ move, name, place, middle, children }: OldPartProps) {
  const box = { x: -56, y: -22, width: 112, height: 44, rx: 12 }
  return (
    <g transform={`translate(${place.x} ${place.y})`}>
      <g
        {...move((time) => {
          const merged = glide((time - MERGE) / (MERGED - MERGE))
          return {
            opacity: glide((time - 0.25) / 0.5) - glide((time - MERGED + 0.1) / 0.1),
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
        <g transform="translate(-34 0)" fill="none" stroke="#c9cacd" strokeWidth="1.7">
          {children}
        </g>
        <text x="-16" y="5" fontSize="14.5">
          {name}
        </text>
      </g>
    </g>
  )
}
