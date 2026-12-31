export { lessToWrite }

import React from 'react'
import { Check, type SceneProps } from '../../../components/Picture/Parts'
import { appear, returns } from '../../../components/Picture/motion'
import { glide } from '../../index/film/time'

/** When the first line is written, and the time from one line to the next */
const START = 0.7
const LINE = 0.11

const lessToWrite = {
  Scene,
  duration: 6.4,
  label:
    'The same button, written twice. With an HTTP API it takes a type, a request, a second type, a route and a check: 33 lines in 3 files. With Telefunc it takes one function: 14 lines in 2 files.',
}

type Lines = [indent: number, length: number][]
type Piece = { name: string; from: number; to: number }

// "Add a to-do", once as a Next.js route with Zod and once with Telefunc: every line that isn't blank
const component: Lines = [
  [0, 12],
  [0, 48],
  [0, 40],
  [0, 60],
  [0, 51],
  [2, 22],
  [4, 33],
  [2, 1],
  [2, 41],
  [0, 1],
]
const request: Lines = [
  [0, 58],
  [2, 44],
  [4, 15],
  [4, 48],
  [4, 30],
  [2, 2],
  [2, 60],
  [2, 28],
  [0, 1],
]
const type: Lines = [
  [0, 23],
  [0, 53],
  [0, 45],
]
const route: Lines = [
  [0, 55],
  [0, 39],
  [0, 46],
  [2, 51],
  [2, 49],
  [2, 15],
  [4, 65],
  [2, 1],
  [2, 40],
  [2, 43],
  [0, 1],
]
const telefunction: Lines = [
  [0, 49],
  [0, 47],
  [2, 29],
  [0, 1],
]
const http = layOut(
  [[...component, ...request], type, route],
  [
    { name: 'Type', from: 10, to: 10 },
    { name: 'Request', from: 11, to: 17 },
    { name: 'Type', from: 20, to: 21 },
    { name: 'Route', from: 24, to: 25 },
    { name: 'Check', from: 26, to: 29 },
  ],
)
const telefunc = layOut([telefunction, component], [{ name: 'Function', from: 1, to: 3 }])

function Scene({ move }: SceneProps) {
  return (
    <>
      <g transform="translate(20 17)">
        <Code move={move} code={http} color="#f5f5f3" />
        <Count lines={33} text="HTTP API, 3 files" />
      </g>
      <g transform="translate(170 17)">
        <Code move={move} code={telefunc} color="var(--brand)" />
        <Count lines={14} text="Telefunc, 2 files" />
      </g>
    </>
  )
}

function Count({ lines, text }: { lines: number; text: string }) {
  return (
    <>
      <text y="190" fontSize="17" fontWeight="600">
        {lines} lines
      </text>
      <text y="206" fontSize="12" fill="#a9abb1">
        {text}
      </text>
    </>
  )
}

/** The files below each other, and each line at the moment it's written */
function layOut(files: Lines[], pieces: Piece[]) {
  const panes: { y: number; height: number }[] = []
  const lines: { x: number; y: number; width: number; at: number; isPiece: boolean }[] = []
  let y = 0
  for (const file of files) {
    const height = file.length * 3.9 + 9
    panes.push({ y, height })
    for (const [i, [indent, length]] of file.entries()) {
      const index = lines.length
      lines.push({
        x: 6 + indent,
        y: y + 5.4 + i * 3.9,
        width: Math.max(1.8, length * 0.95),
        at: START + index * LINE,
        isPiece: pieces.some(({ from, to }) => from <= index && index <= to),
      })
    }
    y += height + 5
  }
  let free = 0
  const names = pieces.map(({ name, from, to }) => {
    // Beside the middle of its lines, and clear of the name above it
    const middle = Math.max(free, (lines[from].y + lines[to].y) / 2 + 1.1)
    free = middle + 14
    return { name, y: middle, at: lines[to].at }
  })
  return { panes, lines, names, height: y - 5, end: START + lines.length * LINE }
}

type CodeProps = SceneProps & { code: ReturnType<typeof layOut>; color: string }

function Code({ move, code, color }: CodeProps) {
  return (
    <>
      {code.panes.map(({ y, height }) => (
        <rect key={y} className="pane" y={y} width="80" height={height} rx="7" />
      ))}
      {code.lines.map(({ x, y, width, at, isPiece }) => (
        <g key={y} transform={`translate(${x} ${y})`}>
          <rect
            width={width}
            height="2.2"
            rx="1.1"
            fill={getColor(isPiece, color)}
            {...move((time) => ({ opacity: written(time, at), transform: `scaleX(${written(time, at)})` }))}
          />
        </g>
      ))}
      {code.names.map(({ name, y, at }) => (
        <text
          key={y}
          x="88"
          y={y + 3.7}
          fontSize="11"
          fill={color}
          {...move((time) => ({ opacity: returns(time, at) }))}
        >
          {name}
        </text>
      ))}
      <g transform={`translate(80 ${code.height})`}>
        <g {...move((time) => appear(returns(time, code.end + 0.1)))}>
          <g transform="scale(0.72)">
            <Check />
          </g>
        </g>
      </g>
    </>
  )
}

function getColor(isPiece: boolean, color: string) {
  if (isPiece) return color
  return '#5d6068'
}

function written(time: number, at: number) {
  return 1 - glide(time / 0.5) + glide((time - at) / 0.24)
}
