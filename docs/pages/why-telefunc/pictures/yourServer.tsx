export { yourServer }

import React from 'react'
import { Arrows, type SceneProps } from '../../../components/Picture/Parts'
import { pulse, returns, translate } from '../../../components/Picture/motion'
import { glide } from '../../index/film/time'
import { Page } from './Parts'

const WRITE = 1.1
const SAVED = 1.8
const ARRIVES = 2.5

const yourServer = {
  Scene,
  duration: 4.6,
  label:
    'Your server and your database in one place. The server writes a row to the database, and both open pages show it as a new shape on their board.',
}

function Scene({ move }: SceneProps) {
  return (
    <>
      <rect className="pane" x="24" y="32" width="116" height="176" rx="14" />
      <Server move={move} />
      <Database move={move} />
      {[72, 168].map((y) => (
        <g key={y} transform={`translate(168 ${y})`}>
          <Arrows move={move} start={ARRIVES - 0.5} end={ARRIVES - 0.1} />
        </g>
      ))}
      <Board move={move} y={32} />
      <Board move={move} y={128} />
    </>
  )
}

function Server({ move }: SceneProps) {
  return (
    <>
      {[48, 74].map((y) => (
        <g key={y} transform={`translate(44 ${y})`}>
          <rect width="76" height="22" rx="6" fill="#3a3c43" />
          <circle cx="12" cy="11" r="3" fill="#777981" />
          <circle
            cx="12"
            cy="11"
            r="3"
            fill="var(--brand)"
            {...move((time) => ({ opacity: pulse(time, 0.7, WRITE) }))}
          />
          <path d="M44 11H64" stroke="#777981" strokeWidth="2.4" />
        </g>
      ))}
    </>
  )
}

/** Each row of the database is a disc, and a shape on the pages */
function Database({ move }: SceneProps) {
  return (
    <g transform="translate(82 176)">
      {[0, 1, 2].map((i) => (
        <g key={i} transform={`translate(0 ${i * -15})`}>
          <Disc />
        </g>
      ))}
      <g transform="translate(0 -45)">
        <g
          {...move((time) => ({
            opacity: returns(time, WRITE),
            transform: translate(0, -20 * glide((time - 0.5) / 0.1) + 20 * glide((time - WRITE - 0.1) / 0.6)),
          }))}
        >
          <Disc />
          <g {...move((time) => ({ opacity: lit(time, SAVED + 0.6) }))}>
            <Disc side="#b5a30f" top="var(--brand)" />
          </g>
        </g>
      </g>
    </g>
  )
}

function Disc({ side = '#8f9198', top = '#e9e9e6' }) {
  return (
    <>
      <path d="M-34 0V10A34 9 0 0 0 34 10V0Z" fill={side} />
      <ellipse rx="34" ry="9" fill={top} />
    </>
  )
}

/** The board on a page: the circle is new */
function Board({ move, y }: SceneProps & { y: number }) {
  return (
    <>
      <Page x={196} y={y} width={100} height={80} />
      <g transform={`translate(196 ${y})`} fill="none" stroke="#f5f5f3" strokeWidth="1.8">
        <rect x="15" y="30" width="26" height="16" rx="4" />
        <path d="M47 38H60M56 34 60 38 56 42" />
        <rect x="66" y="27" width="20" height="20" rx="2" fill="#93dfac" stroke="none" />
        <g {...move((time) => ({ opacity: returns(time, ARRIVES) }))}>
          <NewShape />
          <g stroke="var(--brand)" {...move((time) => ({ opacity: lit(time, ARRIVES + 0.9) }))}>
            <NewShape />
          </g>
        </g>
      </g>
    </>
  )
}

function NewShape() {
  return <ellipse cx="40" cy="60" rx="20" ry="8" />
}

/** Yellow from its first moment on */
function lit(time: number, end: number) {
  return glide((time - 0.5) / 0.1) - glide((time - end) / 0.6)
}
