export { checked }

import React, { type ReactNode } from 'react'
import { Check, type SceneProps } from '../../../components/Picture/Parts'
import { appear, pulse, translate } from '../../../components/Picture/motion'
import { glide } from '../../index/film/time'
import { FunctionSign, Page } from './Parts'

const RIGHT = 1.1
const PASSED = 2.5
const ARRIVED = 3.3
const WRONG = 4.1
const REFUSED = 5.2

const checked = {
  Scene,
  duration: 7,
  label:
    'A page sends two values to a function. The board’s name, “Hike plan”, passes the check and reaches the function. The number 42 is turned back at the check, and never reaches it.',
}
const lanes = { right: 84, wrong: 156 }

function Scene({ move }: SceneProps) {
  return (
    <>
      <Page x={20} y={32} width={88} height={176} />
      {[lanes.right, lanes.wrong].map((y) => (
        <rect key={y} x="28" y={y - 14} width="72" height="28" rx="8" fill="none" stroke="#55575e" />
      ))}

      <rect className="pane" x="212" y="32" width="88" height="176" rx="14" />
      <g transform="translate(256 148)">
        <FunctionSign size={30} />
        <g fill="var(--brand)" {...move(runs)}>
          <FunctionSign size={30} />
        </g>
      </g>
      <rect x="212" y="32" width="88" height="176" rx="14" fill="none" stroke="var(--brand)" {...move(runs)} />

      <Gate move={move} />

      <g transform={`translate(64 ${lanes.right})`}>
        <g {...move((time) => ({ opacity: isThere(time), transform: translate(accepted(time), 0) }))}>
          <Value width={66}>Hike plan</Value>
        </g>
      </g>
      <g transform={`translate(47 ${lanes.wrong})`}>
        <g {...move((time) => ({ opacity: isThere(time), transform: translate(turnedBack(time), 0) }))}>
          <Value width={32}>42</Value>
        </g>
      </g>

      <g transform={`translate(160 ${lanes.right})`}>
        <g {...move((time) => appear(1 - glide(time / 0.4) + glide((time - PASSED) / 0.4)))}>
          <Check />
        </g>
      </g>
      <g transform={`translate(160 ${lanes.wrong})`}>
        <g {...move((time) => appear(1 - glide(time / 0.4) + glide((time - REFUSED + 0.1) / 0.3)))}>
          <Cross />
        </g>
      </g>
    </>
  )
}

/** It opens for the right value only */
function Gate({ move }: SceneProps) {
  function open(time: number) {
    return { transform: `scaleY(${1 - glide((time - RIGHT - 0.35) / 0.4) + glide((time - PASSED + 0.1) / 0.4)})` }
  }
  return (
    <g fill="var(--brand)">
      <rect x="158.5" y="32" width="3" height="34" rx="1.5" />
      <g transform="translate(158.5 64)">
        <rect width="3" height="20" {...move(open)} />
      </g>
      <g transform="translate(158.5 104) scale(1 -1)">
        <rect width="3" height="20" {...move(open)} />
      </g>
      <rect x="158.5" y="102" width="3" height="106" rx="1.5" />
    </g>
  )
}

function Value({ width, children }: { width: number; children: ReactNode }) {
  return (
    <>
      <rect x={-width / 2} y="-13" width={width} height="26" rx="8" fill="#44474f" stroke="#ffffff33" />
      <text y="4.4" fontSize="12.5" textAnchor="middle">
        {children}
      </text>
    </>
  )
}

function Cross() {
  return (
    <>
      <circle r="13" fill="#ff9b8c" stroke="#202125" strokeWidth="2.5" />
      <path d="m-4 -4 8 8M4 -4l-8 8" stroke="#17181b" strokeWidth="2.5" fill="none" />
    </>
  )
}

function isThere(time: number) {
  return 1 - glide(time / 0.45) + glide((time - 0.6) / 0.4)
}

function runs(time: number) {
  return { opacity: pulse(time, ARRIVED - 0.1, ARRIVED + 0.6) }
}

function accepted(time: number) {
  const reset = 192 * glide((time - 0.5) / 0.05)
  const travel = 192 * glide((time - RIGHT) / (ARRIVED - RIGHT))
  return 192 - reset + travel
}

/** To the gate, and a little way back */
function turnedBack(time: number) {
  const there = 1 - glide((time - 0.5) / 0.05) + glide((time - WRONG) / (REFUSED - WRONG))
  const back = 1 - glide((time - 0.5) / 0.05) + glide((time - REFUSED) / 0.5)
  return 95 * there - 14 * back
}
