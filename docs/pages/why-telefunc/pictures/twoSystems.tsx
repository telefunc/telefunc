export { twoSystems }

import React, { type ReactNode } from 'react'
import { Arrows, type SceneProps } from '../../../components/Picture/Parts'
import { appear, pulse, returns, translate } from '../../../components/Picture/motion'
import { glide } from '../../index/film/time'
import { FunctionSign, Page, Task } from './Parts'

const MERGE = 3.5
const CALL = 4.6
const NEW_TASK = 5.6
const DONE = 6.4

const twoSystems = {
  Scene,
  duration: 7.6,
  label:
    'A page that needs an API for its calls, and four more parts for its live updates. One function takes the place of all of them, and the page still changes by itself.',
}

// Where the function will be
const middle = { x: 246, y: 120 }
const parts = [
  { x: 216, y: 128, light: 1.7, icon: <Waves /> },
  { x: 277, y: 122, light: 2, icon: <Channels /> },
  { x: 220, y: 190, light: 2.3, icon: <Queue /> },
  { x: 279, y: 184, light: 2.6, icon: <Person /> },
]
const wires = [
  'M140 128H198',
  'M216 128C246 104 252 138 277 122',
  'M216 128C240 150 252 168 279 184',
  'M277 122C262 150 236 160 220 190',
  'M277 122C292 142 292 160 279 184',
  'M220 190C240 208 256 206 279 184',
  'M140 190H202',
]

function Scene({ move }: SceneProps) {
  return (
    <>
      <Page x={24} y={32} width={116} height={176} />
      {['Buy milk', 'Call Mia', 'Book a table'].map((title, i) => (
        <g key={title} transform={`translate(40 ${86 + i * 30})`}>
          <Task title={title} />
        </g>
      ))}
      <g transform="translate(45.5 86)">
        <g {...move((time) => appear(returns(time, DONE)))}>
          <circle r="5.7" fill="#93dfac" />
          <path d="m-2.4 0.2 1.6 1.6 3.2-3.5" stroke="#17181b" strokeWidth="1.5" fill="none" />
        </g>
      </g>
      <g transform="translate(40 176)">
        <g {...move((time) => ({ opacity: returns(time, NEW_TASK) }))}>
          <Task title="Fix the bike" />
          <g fill="var(--brand)" {...move((time) => ({ opacity: pulse(time, NEW_TASK, NEW_TASK + 0.5) }))}>
            <Task title="Fix the bike" />
          </g>
        </g>
      </g>

      <g {...move((time) => ({ opacity: wired(time) }))}>
        <g transform="translate(168 62)">
          <Arrows move={move} start={1} end={1.4} color="#f5f5f3" />
        </g>
        <g fill="none" stroke="#777981" strokeWidth="1.6">
          {wires.map((d) => (
            <path key={d} d={d} />
          ))}
        </g>
      </g>
      <OldPart move={move} x={246} y={62} light={1.2} width={100} height={52}>
        <text y="5.4" fontSize="16" fontWeight="600" textAnchor="middle">
          API
        </text>
      </OldPart>
      {parts.map(({ icon, ...part }) => (
        <OldPart key={part.light} move={move} {...part} width={36} height={36}>
          <g fill="none" stroke="#c9cacd" strokeWidth="1.8">
            {icon}
          </g>
        </OldPart>
      ))}

      <g {...move((time) => ({ opacity: returns(time, MERGE + 0.6) }))}>
        <g transform="translate(168 109)">
          <Arrows move={move} start={CALL} end={CALL + 0.4} />
        </g>
        <g transform="translate(168 131) scale(-1 1)">
          <Arrows move={move} start={NEW_TASK - 0.45} end={DONE - 0.1} />
        </g>
      </g>
      <g transform={`translate(${middle.x} ${middle.y})`}>
        <g {...move((time) => appear(returns(time, MERGE + 0.45)))}>
          <rect className="pane" x="-50" y="-36" width="100" height="72" rx="14" style={{ stroke: 'var(--brand)' }} />
          <g fill="var(--brand)">
            <FunctionSign size={30} />
          </g>
        </g>
      </g>
    </>
  )
}

/** The two systems, connected to the page */
function wired(time: number) {
  return glide((time - 0.35) / 0.5) - glide((time - MERGE + 0.2) / 0.4)
}

type OldPartProps = SceneProps & {
  x: number
  y: number
  width: number
  height: number
  light: number
  children: ReactNode
}

/** A part of the two systems: it goes where the function comes */
function OldPart({ move, x, y, width, height, light, children }: OldPartProps) {
  const size = { x: -width / 2, y: -height / 2, width, height, rx: 10 }
  return (
    <g transform={`translate(${x} ${y})`}>
      <g
        {...move((time) => {
          const merged = glide((time - MERGE) / 0.8)
          return {
            opacity: glide((time - 0.35) / 0.5) - glide((time - MERGE - 0.35) / 0.4),
            transform: translate((middle.x - x) * merged, (middle.y - y) * merged),
          }
        })}
      >
        <rect className="pane" {...size} />
        <rect
          {...size}
          fill="none"
          stroke="#f5f5f3"
          strokeWidth="1.4"
          {...move((time) => ({ opacity: pulse(time, light, light + 0.3) }))}
        />
        <g {...move((time) => ({ opacity: 1 - glide((time - MERGE) / 0.35) }))}>{children}</g>
      </g>
    </g>
  )
}

function Waves() {
  return (
    <>
      <circle r="1.4" />
      <path d="M-4.6 -4.6a6.5 6.5 0 0 0 0 9.2M4.6 -4.6a6.5 6.5 0 0 1 0 9.2M-7.8 -7.8a11 11 0 0 0 0 15.6M7.8 -7.8a11 11 0 0 1 0 15.6" />
    </>
  )
}

function Channels() {
  return <path d="M-3 -8 -5 8M5 -8 3 8M-8 -3.5H8M-8 3.5H8" />
}

function Queue() {
  return <path d="M-8 -6H8M-8 0H8M-8 6H2" />
}

function Person() {
  return (
    <>
      <circle cy="-4" r="3.6" />
      <path d="M-7.5 8a7.5 7 0 0 1 15 0" />
    </>
  )
}
