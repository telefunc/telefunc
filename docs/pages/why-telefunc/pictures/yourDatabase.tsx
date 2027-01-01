export { yourDatabase }

import React from 'react'
import type { SceneProps } from '../../../components/Picture/Parts'
import { moves, returns, translate } from '../../../components/Picture/motion'
import { Page } from './Parts'

const duration = 5
/** A new row comes to your database */
const ROW = 1
/** With Convex or Firestore, it goes on to theirs */
const CROSS = ROW + 0.8

const label =
  'Two ways to a live page. With Convex or Firestore, a new row goes into their database, your own Postgres stays empty, and your page shows what their database has. With Telefunc, the row stays in your Postgres, and your page shows it from there.'

/** How much higher a row is than the one below it */
const STEP = 15
/** How far above its place a row appears */
const ABOVE = 20
const QUIET = '#a5a6ac'

/** Where each thing stands, from left to right */
type Layout = {
  name: { x: number; y: number }
  /** The height of each half, and where its databases stand in it */
  half: { height: number; floor: number }
  yours: number
  theirs: number
  page: { x: number; width: number }
  fontSize: number
}

const wide: Layout = {
  name: { x: 32, y: 63 },
  half: { height: 128, floor: 72 },
  yours: 310,
  theirs: 520,
  page: { x: 728, width: 140 },
  fontSize: 18,
}
const narrow: Layout = {
  name: { x: 16, y: 32 },
  half: { height: 160, floor: 104 },
  yours: 69,
  theirs: 185,
  page: { x: 290, width: 92 },
  fontSize: 15.5,
}

function createScene(layout: Layout) {
  const { name, half } = layout
  const standing = `translate(0 ${half.floor}) scale(0.8)`
  return function Scene({ move }: SceneProps) {
    return (
      <>
        <text {...name} fontSize="15" fill={QUIET}>
          Convex or Firestore
        </text>
        <g transform={standing}>
          <TheirDatabase move={move} layout={layout} />
        </g>
        <g transform={`translate(0 ${half.height})`}>
          <path d="M0 0H720" stroke="#ffffff14" />
          <text {...name} fontSize="15">
            Telefunc
          </text>
          <g transform={standing}>
            <YourDatabase move={move} layout={layout} />
          </g>
        </g>
      </>
    )
  }
}

type HalfProps = SceneProps & { layout: Layout }

function TheirDatabase({ move, layout }: HalfProps) {
  const { yours, theirs, fontSize } = layout
  return (
    <>
      <g fontSize={fontSize} textAnchor="middle" fill={QUIET}>
        <text x={yours} y="44">
          Your Postgres
        </text>
        <text x={theirs} y="44">
          Their database
        </text>
      </g>
      <g transform={`translate(${yours} 0)`}>
        <Empty />
      </g>
      <g transform={`translate(${theirs} 0)`}>
        <Rows />
        <g
          {...move((time) => {
            const x = (yours - theirs) * (1 - moves(time, CROSS))
            const above = ABOVE * (1 - moves(time, CROSS + 0.35))
            return { opacity: returns(time, ROW), transform: translate(x, -3 * STEP - above) }
          })}
        >
          <Row />
        </g>
      </g>
      <LivePage move={move} layout={layout} from={theirs} at={CROSS + 1.1} color="#f5f5f3" />
    </>
  )
}

function YourDatabase({ move, layout }: HalfProps) {
  const { yours, fontSize } = layout
  return (
    <>
      <text x={yours} y="44" fontSize={fontSize} textAnchor="middle">
        Your Postgres
      </text>
      <g transform={`translate(${yours} 0)`}>
        <Rows />
        <g
          {...move((time) => {
            const above = ABOVE * (1 - moves(time, ROW))
            return { opacity: returns(time, ROW), transform: translate(0, -3 * STEP - above) }
          })}
        >
          <Row side="#b5a30f" top="var(--brand)" />
        </g>
      </g>
      <LivePage move={move} layout={layout} from={yours} at={ROW + 0.8} color="var(--brand)" />
    </>
  )
}

type LivePageProps = HalfProps & { from: number; at: number; color: string }

/** It shows the rows of the database it is connected to */
function LivePage({ move, layout, from, at, color }: LivePageProps) {
  const { x, width } = layout.page
  const line = width - 28
  return (
    <>
      <path d={`M${from + 48} -18H${x - 14}`} stroke="#f5f5f34d" strokeWidth="2" />
      <Page x={x} y={-64} width={width} height={92} bar={26} />
      <g transform={`translate(${x + 14} -28)`}>
        {[0.86, 0.6, 0.78].map((length, i) => (
          <rect key={length} y={i * 13} width={line * length} height="5" rx="2.5" fill="#c9cacd" />
        ))}
        <g {...move((time) => ({ opacity: returns(time, at) }))}>
          <rect y="39" width={line * 0.7} height="5" rx="2.5" fill={color} />
        </g>
      </g>
    </>
  )
}

/** A database without a row */
function Empty() {
  return (
    <path
      d="M-34 -45V10A34 9 0 0 0 34 10V-45A34 9 0 0 0 -34 -45A34 9 0 0 0 34 -45"
      fill="#ffffff08"
      stroke="#ffffff38"
      strokeWidth="1.6"
    />
  )
}

/** The rows that are there from the start */
function Rows() {
  return [0, 1, 2].map((i) => (
    <g key={i} transform={`translate(0 ${i * -STEP})`}>
      <Row />
    </g>
  ))
}

function Row({ side = '#8f9198', top = '#e9e9e6' }) {
  return (
    <>
      <path d="M-34 0V10A34 9 0 0 0 34 10V0Z" fill={side} />
      <ellipse rx="34" ry="9" fill={top} />
    </>
  )
}

const yourDatabase = {
  beside: { Scene: createScene(wide), viewBox: '0 0 720 256', duration, label },
  below: { Scene: createScene(narrow), viewBox: '0 0 320 320', duration, label },
}
