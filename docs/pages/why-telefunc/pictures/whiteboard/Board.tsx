export { Board }

import React, { type ReactNode } from 'react'
import type { SceneProps } from '../../../../components/Picture/Parts'
import { appear, type Motion, pulse, returns } from '../../../../components/Picture/motion'
import { glide } from '../../../index/film/time'
import { Page } from '../Parts'
import { CONNECT, DRAW, LOAD, POINT, SHARE, type Stop, TALK, talking, travel } from './story'

const mia = { name: 'Mia', color: '#7a4ff0', face: '#cdaaff' }
const ben = { name: 'Ben', color: '#2f6fed', face: '#91c6ff' }

// Their names never cross a word on the board
const miaPoints: Stop[] = [
  { at: 0, x: 240, y: 70 },
  { at: POINT + 0.1, x: 232, y: 184 },
  { at: SHARE, x: 232, y: 104 },
  { at: DRAW, x: 232, y: 216 },
  { at: DRAW + 1.5, x: 110, y: 222 },
  { at: DRAW + 2.3, x: 78, y: 176 },
  { at: CONNECT + 0.6, x: 110, y: 138 },
]
const benPoints: Stop[] = [
  { at: 0, x: 148, y: 214 },
  { at: POINT, x: 88, y: 158 },
  { at: SHARE, x: 88, y: 98 },
  { at: DRAW - 1.4, x: 130, y: 44 },
  { at: DRAW - 0.9, x: 246, y: 44 },
  { at: DRAW - 0.4, x: 246, y: 66 },
  { at: DRAW + 0.25, x: 168, y: 116 },
  { at: CONNECT - 1, x: 209, y: 121 },
  { at: CONNECT, x: 209, y: 153 },
  { at: CONNECT + 1.1, x: 244, y: 126 },
]
const notePlaces: Stop[] = [
  { at: 0, x: 208, y: 172 },
  { at: SHARE, x: 208, y: 92 },
  { at: DRAW, x: 208, y: 204 },
]
const startPlaces: Stop[] = [
  { at: 0, x: 66, y: 152 },
  { at: SHARE, x: 66, y: 92 },
]

/** A page with a whiteboard, where Mia and Ben plan a hike */
function Board({ move }: SceneProps) {
  return (
    <>
      <Page x={0} y={0} width={300} height={260} bar={38} />
      <path d="M0.5 38H299.5" stroke="#ffffff1a" />
      <text x="48" y="23.4" fontSize="13" letterSpacing="0">
        Hike plan
      </text>
      <People move={move} />

      <Shape move={move} places={startPlaces} at={LOAD}>
        <rect x="-38" y="-21" width="76" height="42" rx="9" fill="#ffffff0d" stroke="#f5f5f3" strokeWidth="1.8" />
        <text y="4.6" fontSize="13.5" textAnchor="middle">
          Start
        </text>
        <path d="M49 0H98M90 -6.5 98 0 90 6.5" fill="none" stroke="#f5f5f3" strokeWidth="1.8" />
        <Held move={move} moves={[SHARE]} color={ben.face} width={86} height={52} />
      </Shape>
      <Shape move={move} places={notePlaces} at={LOAD + 0.15}>
        <rect x="-35" y="-32" width="70" height="64" rx="4" fill="#93dfac" />
        <text y="4.6" fontSize="13.5" textAnchor="middle" fill="#17181b">
          Lunch?
        </text>
        <Held move={move} moves={[SHARE, DRAW]} color={mia.face} width={80} height={74} />
      </Shape>
      <Lake move={move} />
      <WayToLunch move={move} />

      <Pointer move={move} person={ben} points={benPoints} at={POINT} />
      <Pointer move={move} person={mia} points={miaPoints} at={POINT + 0.1} />
    </>
  )
}

/** Who's here, and who talks */
function People({ move }: SceneProps) {
  return (
    <>
      <g {...move((time) => ({ opacity: returns(time, TALK) }))}>
        <rect x="201" y="6.5" width="62" height="25" rx="12.5" fill="#cdaaff2e" />
        <g stroke={mia.face} strokeWidth="2.6">
          {[0, 1, 2, 3].map((i) => (
            <g key={i} transform={`translate(${212 + i * 5.6} 19)`}>
              <path d="M0 -1V1" vectorEffect="non-scaling-stroke" {...move(voiceBar(i))} />
            </g>
          ))}
        </g>
      </g>
      <Face move={move} person={mia} x={251} at={POINT + 0.1} />
      <Face move={move} person={ben} x={279} at={POINT} />
    </>
  )
}

const quiet = [1.6, 3.6, 2.6, 1.4]

function voiceBar(index: number): Motion {
  return (time) => {
    const wave = 0.5 + 0.5 * Math.sin(time * (8.4 + index * 1.3) + index * 2.1)
    const height = quiet[index] + talking(time) * (1 + 4.4 * wave)
    return { transform: `scaleY(${height.toFixed(2)})` }
  }
}

type PersonProps = SceneProps & { person: typeof mia; at: number }

function Face({ move, person, x, at }: PersonProps & { x: number }) {
  return (
    <g transform={`translate(${x} 19)`}>
      <g {...move((time) => appear(returns(time, at)))}>
        <circle r="11" fill={person.face} />
        <text y="4.2" fontSize="12" fontWeight="600" textAnchor="middle" fill="#141517">
          {person.name.slice(0, 1)}
        </text>
      </g>
    </g>
  )
}

function Pointer({ move, person, points, at }: PersonProps & { points: Stop[] }) {
  return (
    <g fill={person.color} {...move((time) => ({ opacity: returns(time, at), transform: travel(time, points) }))}>
      <path d="M0 0 17 9.5 9.1 11.5 5.5 19.2Z" stroke="white" strokeWidth="1.3" />
      <rect x="14" y="13" width="38" height="21" rx="6" />
      <text x="33" y="27.8" fontSize="12.5" fontWeight="600" textAnchor="middle" fill="white">
        {person.name}
      </text>
    </g>
  )
}

type ShapeProps = SceneProps & { places: Stop[]; at: number; children: ReactNode }

function Shape({ move, places, at, children }: ShapeProps) {
  return (
    <g {...move((time) => ({ transform: travel(time, places) }))}>
      <g {...move((time) => appear(returns(time, at)))}>{children}</g>
    </g>
  )
}

type HeldProps = SceneProps & { moves: number[]; color: string; width: number; height: number }

/** The frame around a shape while someone moves it, in their color */
function Held({ move, moves, color, width, height }: HeldProps) {
  return (
    <rect
      x={-width / 2}
      y={-height / 2}
      width={width}
      height={height}
      rx="6"
      fill="none"
      stroke={color}
      strokeWidth="1.4"
      {...move((time) => {
        let opacity = 0
        for (const at of moves) opacity += pulse(time, at - 0.25, at + 1)
        return { opacity }
      })}
    />
  )
}

/** Ben draws it from its first corner to the one across */
function Lake({ move }: SceneProps) {
  return (
    <g transform="translate(246 66)">
      <g {...move((time) => drawn(time, DRAW + 0.25))}>
        <ellipse
          cx="-39"
          cy="25"
          rx="39"
          ry="25"
          fill="#91c6ff2e"
          stroke="#91c6ff"
          strokeWidth="1.8"
          vectorEffect="non-scaling-stroke"
        />
      </g>
      <text
        x="-39"
        y="29.6"
        fontSize="13.5"
        textAnchor="middle"
        {...move((time) => ({ opacity: returns(time, DRAW + 1.3) }))}
      >
        Lake
      </text>
    </g>
  )
}

function WayToLunch({ move }: SceneProps) {
  return (
    <g transform="translate(208 122)" fill="none" stroke="#f5f5f3" strokeWidth="1.8">
      <path
        d="M0 0V41M-6.5 33 0 41 6.5 33"
        vectorEffect="non-scaling-stroke"
        {...move((time) => drawn(time, CONNECT))}
      />
    </g>
  )
}

function drawn(time: number, at: number) {
  const size = 1 - glide((time - 0.5) / 0.05) + glide((time - at) / 0.95)
  return { opacity: 1 - glide(time / 0.5) + glide((time - at) / 0.3), transform: `scale(${size})` }
}
