export { topology }

import React from 'react'
import { Chevrons, type SceneProps } from '../../../components/Picture/Parts'
import { appear, pulse, returns, signal } from '../../../components/Picture/motion'

// When the message reaches each part
const DRAWN = 0.5
const AT_ROOM = 1.7
const LEAVES_ROOM = 2.2
const AT_CONNECTIONS = 2.9
const ARRIVES = 3.5

const label =
  'Two regions, Europe and America. In each, three pages are connected to one Durable Object, which holds the connections of the region. Each room has a Durable Object of its own. A page in Europe draws a circle. It goes to Room A, and from there once to the connections of each region, and on to every page in Room A.'

type Place = { x: number; y: number }
type Turned = Place & { turn: number }
type Line = { d: string; arrows: Turned }
type Layout = { europe: Place; america: Place; overseas: Line }

const beside: Layout = {
  europe: { x: 24, y: 20 },
  america: { x: 396, y: 20 },
  overseas: { d: 'M304 278C384 278 350 168 446 168', arrows: { x: 366, y: 223, turn: -56 } },
}
const below: Layout = {
  europe: { x: 10, y: 10 },
  america: { x: 10, y: 330 },
  overseas: { d: 'M290 268C298 268 300 274 300 284V458C300 470 290 478 260 478', arrows: { x: 300, y: 320, turn: 90 } },
}

const PAGES = [56, 150, 244]
const LEFT = { d: 'M82 236V170', x: 82 }
const RIGHT = { d: 'M218 236V170', x: 218 }

function Scene({ move, layout }: SceneProps & { layout: Layout }) {
  const { europe, america, overseas } = layout
  return (
    <>
      <Region name="Europe" place={europe}>
        <Message move={move} line={fromPage(0)} start={DRAWN + 0.1} />
        <Message move={move} line={{ d: RIGHT.d, arrows: { x: RIGHT.x, y: 203, turn: 90 } }} start={DRAWN + 0.6} />
        <Message move={move} line={{ d: RIGHT.d, arrows: { x: RIGHT.x, y: 203, turn: -90 } }} start={LEAVES_ROOM} />
        <Message move={move} line={toPage(1)} start={AT_CONNECTIONS} />
        <Page move={move} x={PAGES[0]} circleAt={DRAWN} />
        <Page move={move} x={PAGES[1]} circleAt={ARRIVES} />
        <Page move={move} x={PAGES[2]} />
        <DurableObject x={30} y={126} width={240} name="Connections" />
        <DurableObject x={20} y={236} width={124} name="Room B" />
        <DurableObject x={156} y={236} width={124} name="Room A">
          <g {...move((time) => ({ opacity: pulse(time, AT_ROOM - 0.2, LEAVES_ROOM) }))}>
            <rect width="124" height="44" rx="12" fill="none" stroke="var(--brand)" strokeWidth="2" />
          </g>
        </DurableObject>
      </Region>
      <Region name="America" place={america}>
        <Message move={move} line={toPage(0)} start={AT_CONNECTIONS} />
        <Message move={move} line={toPage(2)} start={AT_CONNECTIONS} />
        <Page move={move} x={PAGES[0]} circleAt={ARRIVES} />
        <Page move={move} x={PAGES[1]} />
        <Page move={move} x={PAGES[2]} circleAt={ARRIVES} />
      </Region>
      <Wire d={overseas.d} />
      <Message move={move} line={overseas} start={LEAVES_ROOM} />
      <g transform={`translate(${america.x} ${america.y})`}>
        <DurableObject x={30} y={126} width={240} name="Connections" />
        <DurableObject x={20} y={236} width={124} name="Room C" />
        <DurableObject x={156} y={236} width={124} name="Room D" />
      </g>
    </>
  )
}

function fromPage(i: number): Line {
  return { d: `M${PAGES[i]} 90V126`, arrows: { x: PAGES[i], y: 108, turn: 90 } }
}
function toPage(i: number): Line {
  return { ...fromPage(i), arrows: { x: PAGES[i], y: 108, turn: -90 } }
}

function Region({ name, place, children }: { name: string; place: Place; children: React.ReactNode }) {
  return (
    <g transform={`translate(${place.x} ${place.y})`}>
      <rect width="300" height="300" rx="18" fill="#ffffff08" />
      <text x="20" y="28" fontSize="14" fill="#a5a7ae">
        {name}
      </text>
      {PAGES.map((x, i) => (
        <Wire key={x} d={fromPage(i).d} />
      ))}
      <Wire d={LEFT.d} />
      <Wire d={RIGHT.d} />
      {children}
    </g>
  )
}

function Wire({ d }: { d: string }) {
  return <path d={d} fill="none" stroke="#5d6068" strokeWidth="1.8" />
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

type DurableObjectProps = Place & { width: number; name: string; children?: React.ReactNode }

function DurableObject({ x, y, width, name, children }: DurableObjectProps) {
  return (
    <g transform={`translate(${x} ${y})`}>
      <rect className="pane" width={width} height="44" rx="12" />
      <g transform="translate(24 22) scale(0.9)" fill="none" stroke="#f5f5f3" strokeWidth="1.9">
        <path d="M0 -10 8.7 -5V5L0 10 -8.7 5V-5Z" />
        <path d="M-8.7 -5 0 0 8.7 -5M0 0V10" />
      </g>
      <text x="42" y="27" fontSize="15">
        {name}
      </text>
      {children}
    </g>
  )
}

/** The pages in Room A share a board, and at `circleAt` a circle appears on it. */
function Page({ move, x, circleAt }: SceneProps & { x: number; circleAt?: number }) {
  return (
    <g transform={`translate(${x - 36} 40)`}>
      <rect className="pane" width="72" height="50" rx="9" />
      {[0, 1, 2].map((i) => (
        <circle key={i} cx={10 + i * 6} cy="9" r="1.6" fill="#5d6068" />
      ))}
      {circleAt === undefined && <path d="M12 24H52M12 32H44M12 40H30" stroke="#5d6068" strokeWidth="2.4" />}
      {circleAt !== undefined && (
        <>
          <rect x="13" y="21" width="18" height="18" rx="3" fill="#93dfac" />
          <g transform="translate(50 30)">
            <circle r="9" fill="var(--brand)" {...move((time) => appear(returns(time, circleAt)))} />
          </g>
        </>
      )}
    </g>
  )
}

const duration = 5.6
const topology = {
  beside: {
    Scene: ({ move }: SceneProps) => <Scene move={move} layout={beside} />,
    viewBox: '0 0 720 340',
    duration,
    label,
  },
  below: {
    Scene: ({ move }: SceneProps) => <Scene move={move} layout={below} />,
    viewBox: '0 0 320 640',
    duration,
    label,
  },
}
