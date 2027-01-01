export { Arrows, Chevrons, Check }
export type { SceneProps }

import React from 'react'
import { type Motion, signal } from './motion'
import type { Picture } from './play'
import './Picture.css'

type SceneProps = { move: Picture['move'] }

type ArrowsProps = SceneProps & { start: number; end: number; color?: string }

function Arrows({ move, start, end, color }: ArrowsProps) {
  return <Chevrons move={move} light={(i) => signal(start, end, i)} color={color} />
}

type ChevronsProps = SceneProps & { light: (index: number) => Motion; color?: string }

function Chevrons({ move, light, color = 'var(--brand)' }: ChevronsProps) {
  return (
    <g fill="none" stroke="#edefef" strokeWidth="2.4">
      {[0, 1, 2].map((i) => (
        <g key={i} transform={`translate(${i * 13 - 13} 0)`}>
          <path d="M-3 -5.3 2.8 0 -3 5.3" opacity={0.19 + i * 0.13} />
          <path d="M-3 -5.3 2.8 0 -3 5.3" stroke={color} {...move(light(i))} />
        </g>
      ))}
    </g>
  )
}

function Check() {
  return (
    <>
      <circle r="13" fill="#93dfac" stroke="#202125" strokeWidth="2.5" />
      <path d="m-4.5 0 3 3 6-6.5" stroke="#17181b" strokeWidth="2.5" fill="none" />
    </>
  )
}
