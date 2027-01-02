export { updates }

import React from 'react'
import { Chevrons, type SceneProps } from '../../components/Picture/Parts'
import { appear, pulse, returns, signal } from '../../components/Picture/motion'

// When each part has its moment
const TYPED = 0.5
const AT_SERVER = 1.3
const SAVED = 2
const LEAVES_SERVER = 2.5
const ARRIVES = 3.2

const label =
  'Three pages, your server and your database. Two pages show the to-dos of Mia, and one shows those of Ben. Mia adds “Tea” on one page. Your server writes it to the database, and runs onLoad() again for the two pages of Mia. Both show “Tea”. The page of Ben stays as it is.'

type Place = { x: number; y: number }
type Line = { d: string; arrows: Place & { turn: number } }
type Layout = { pages: Place[]; server: Place; database: Place; lines: Line[]; query: Line }

const beside: Layout = {
  pages: [
    { x: 24, y: 24 },
    { x: 24, y: 128 },
    { x: 24, y: 232 },
  ],
  server: { x: 292, y: 132 },
  database: { x: 536, y: 86 },
  lines: [
    { d: 'M166 64C230 64 230 156 292 156', arrows: { x: 230, y: 110, turn: 56 } },
    { d: 'M166 168H292', arrows: { x: 229, y: 168, turn: 0 } },
    { d: 'M166 272C230 272 230 180 292 180', arrows: { x: 230, y: 226, turn: -56 } },
  ],
  query: { d: 'M444 168H536', arrows: { x: 490, y: 168, turn: 0 } },
}
const below: Layout = {
  pages: [
    { x: 8, y: 8 },
    { x: 176, y: 8 },
    { x: 8, y: 104 },
  ],
  server: { x: 87, y: 236 },
  database: { x: 83, y: 364 },
  lines: [
    { d: 'M150 60C168 60 168 120 168 236', arrows: { x: 167, y: 164, turn: 90 } },
    { d: 'M247 88C247 180 196 160 196 236', arrows: { x: 220, y: 160, turn: 124 } },
    { d: 'M79 184C79 216 134 200 134 236', arrows: { x: 106, y: 208, turn: 24 } },
  ],
  query: { d: 'M163 308V364', arrows: { x: 163, y: 336, turn: 90 } },
}

function Scene({ move, layout }: SceneProps & { layout: Layout }) {
  const { pages, server, database, lines, query } = layout
  return (
    <>
      {[...lines, query].map(({ d }) => (
        <path key={d} d={d} fill="none" stroke="#5d6068" strokeWidth="1.8" />
      ))}
      <Message move={move} line={lines[0]} start={TYPED + 0.2} />
      <Message move={move} line={query} start={AT_SERVER + 0.1} />
      <Message move={move} line={turned(lines[0])} start={LEAVES_SERVER} />
      <Message move={move} line={turned(lines[1])} start={LEAVES_SERVER} />
      <List move={move} place={pages[0]} name="Mia" rows={['Milk', 'Bread']} addedAt={TYPED} />
      <List move={move} place={pages[1]} name="Mia" rows={['Milk', 'Bread']} addedAt={ARRIVES} />
      <List move={move} place={pages[2]} name="Ben" rows={['Paint']} />
      <Server move={move} place={server} />
      <Table move={move} place={database} />
    </>
  )
}

function turned({ d, arrows }: Line): Line {
  return { d, arrows: { ...arrows, turn: arrows.turn + 180 } }
}

/** The line lights up, and arrows on it show which way the message goes. They are there only while it passes. */
function Message({ move, line, start }: SceneProps & { line: Line; start: number }) {
  const { d, arrows } = line
  const end = start + 0.5
  return (
    <g {...move((time) => ({ opacity: pulse(time, start, end) }))}>
      <path d={d} fill="none" stroke="var(--brand)" strokeWidth="2.4" />
      <g transform={`translate(${arrows.x} ${arrows.y}) rotate(${arrows.turn}) scale(0.72)`}>
        <rect x="-24" y="-11" width="48" height="22" rx="8" fill="#1b1c1f" />
        <Chevrons move={move} light={(i) => signal(start, end, i)} />
      </g>
    </g>
  )
}

type ListProps = SceneProps & { place: Place; name: string; rows: string[]; addedAt?: number }

/** A page with somebody's to-dos. At `addedAt`, the new one appears. */
function List({ move, place, name, rows, addedAt }: ListProps) {
  return (
    <g transform={`translate(${place.x} ${place.y})`}>
      <rect className="pane" width="142" height="80" rx="11" />
      <text x="14" y="24" fontSize="13" fill="#a5a7ae">
        {name}
      </text>
      <text x="14" y="46" fontSize="14">
        {rows.join(', ')}
      </text>
      {addedAt !== undefined && (
        <g transform="translate(36 62)">
          <g {...move((time) => appear(returns(time, addedAt)))}>
            <rect x="-22" y="-10" width="44" height="21" rx="6" fill="var(--brand)" />
            <text y="5" fontSize="13" fontWeight="600" fill="#17181b" textAnchor="middle">
              Tea
            </text>
          </g>
        </g>
      )}
    </g>
  )
}

function Server({ move, place }: SceneProps & { place: Place }) {
  return (
    <g transform={`translate(${place.x} ${place.y})`}>
      <rect className="pane" width="152" height="72" rx="12" />
      <text x="76" y="30" fontSize="13" fill="#a5a7ae" textAnchor="middle">
        Your server
      </text>
      <text x="76" y="53" fontSize="15" textAnchor="middle" fontFamily="var(--dp-font-mono)">
        onLoad()
      </text>
      <g {...move((time) => ({ opacity: pulse(time, SAVED, LEAVES_SERVER + 0.2) }))}>
        <rect width="152" height="72" rx="12" fill="none" stroke="var(--brand)" strokeWidth="2" />
      </g>
    </g>
  )
}

const TODOS = [
  ['Mia', 'Milk'],
  ['Mia', 'Bread'],
  ['Ben', 'Paint'],
]

function Table({ move, place }: SceneProps & { place: Place }) {
  return (
    <g transform={`translate(${place.x} ${place.y})`}>
      <rect className="pane" width="160" height="164" rx="12" />
      <text x="16" y="28" fontSize="13" fill="#a5a7ae">
        Your database
      </text>
      {TODOS.map((row, i) => (
        <Row key={row[1]} row={row} y={56 + i * 28} />
      ))}
      <g {...move((time) => ({ opacity: returns(time, SAVED) }))}>
        <rect x="8" y={37 + TODOS.length * 28} width="144" height="28" rx="7" fill="var(--brand)" opacity="0.18" />
        <Row row={['Mia', 'Tea']} y={56 + TODOS.length * 28} />
      </g>
    </g>
  )
}

function Row({ row, y }: { row: string[]; y: number }) {
  return (
    <>
      <text x="16" y={y} fontSize="14" fill="#a5a7ae">
        {row[0]}
      </text>
      <text x="64" y={y} fontSize="14">
        {row[1]}
      </text>
    </>
  )
}

const duration = 5.2
const updates = {
  beside: {
    Scene: ({ move }: SceneProps) => <Scene move={move} layout={beside} />,
    viewBox: '0 0 720 336',
    duration,
    label,
  },
  below: {
    Scene: ({ move }: SceneProps) => <Scene move={move} layout={below} />,
    viewBox: '0 0 326 536',
    duration,
    label,
  },
}
