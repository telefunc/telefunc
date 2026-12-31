export { yourServer }

import React from 'react'
import { Arrows, type SceneProps } from '../../../components/Picture/Parts'
import { move as at, pulse, returns } from '../../../components/Picture/motion'
import { glide } from '../../index/film/time'
import { Page } from './Parts'

const WRITE = 1.1
const SAVED = 1.8
const ARRIVES = 2.5

const yourServer = {
  Scene,
  duration: 4.6,
  label:
    'Your server and your database in one place. The server writes a row to the database, and both open pages show it.',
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
      <Rows move={move} y={32} />
      <Rows move={move} y={128} />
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

/** Each row of the database is a disc, and a line on the pages */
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
            transform: at(0, -20 * glide((time - 0.5) / 0.1) + 20 * glide((time - WRITE - 0.1) / 0.6)),
          }))}
        >
          <Disc />
          <g {...move((time) => ({ opacity: lit(time, WRITE, SAVED + 0.6) }))}>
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

function Rows({ move, y }: SceneProps & { y: number }) {
  return (
    <>
      <Page x={196} y={y} width={100} height={80} />
      <g transform={`translate(211 ${y + 30})`}>
        <Row width={56} />
        <g transform="translate(0 12)">
          <Row width={44} />
        </g>
        <g transform="translate(0 24)">
          <Row width={62} />
        </g>
        <g transform="translate(0 36)">
          <g {...move((time) => ({ opacity: returns(time, ARRIVES) }))}>
            <Row width={50} />
            <g fill="var(--brand)" {...move((time) => ({ opacity: lit(time, ARRIVES, ARRIVES + 0.9) }))}>
              <Row width={50} />
            </g>
          </g>
        </g>
      </g>
    </>
  )
}

function Row({ width }: { width: number }) {
  return <rect y="-2" width={width} height="4" rx="2" />
}

/** Yellow from its first moment on */
function lit(time: number, start: number, end: number) {
  return glide((time - 0.5) / 0.1) - glide((time - end) / 0.6)
}
