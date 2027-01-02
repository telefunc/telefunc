export { oneCall }

import React, { type ReactNode } from 'react'
import { Check, type SceneProps } from '../../../components/Picture/Parts'
import { appear, moves, pulse, returns, translate } from '../../../components/Picture/motion'
import { glide } from '../../index/time'
import { FunctionSign, Page } from './Parts'

const CALLS = 0.9
const RUNS = 1.8
const ANSWERS = 2.6
const ARRIVES = 3.5

const oneCall = {
  Scene,
  duration: 5.2,
  label:
    'The browser sends “Buy milk” to your server. Your function runs there, and the saved to-do comes back to the page.',
}
const inBrowser = 82
const onServer = 256

function Scene({ move }: SceneProps) {
  return (
    <>
      <Page x={20} y={24} width={124} height={164} />
      {[76, 140].map((y) => (
        <rect key={y} x="46" y={y - 15} width="72" height="30" rx="9" fill="none" stroke="#55575e" />
      ))}
      <rect className="pane" x="212" y="24" width="88" height="164" rx="14" />
      <g transform={`translate(${onServer} 108)`}>
        <FunctionSign size={30} />
        <g fill="var(--brand)" {...move(runs)}>
          <FunctionSign size={30} />
        </g>
      </g>
      <rect x="212" y="24" width="88" height="164" rx="14" fill="none" stroke="var(--brand)" {...move(runs)} />

      <g transform={`translate(${inBrowser} 76)`}>
        <g {...move((time) => ({ opacity: isCalling(time), transform: translate(way(time, CALLS), 0) }))}>
          <Todo>Buy milk</Todo>
        </g>
      </g>
      <g transform={`translate(${onServer} 140)`}>
        <g
          {...move((time) => ({ opacity: returns(time, ANSWERS - 0.3), transform: translate(-way(time, ANSWERS), 0) }))}
        >
          <Todo>Buy milk</Todo>
        </g>
      </g>
      <g transform={`translate(${inBrowser + 36} 126)`}>
        <g {...move((time) => appear(returns(time, ARRIVES)))}>
          <Check />
        </g>
      </g>

      <g fill="#a3a5ad" fontSize="13" textAnchor="middle">
        <text x={inBrowser} y="214">
          Browser
        </text>
        <text x={onServer} y="214">
          Your server
        </text>
      </g>
    </>
  )
}

function Todo({ children }: { children: ReactNode }) {
  return (
    <>
      <rect x="-34" y="-13" width="68" height="26" rx="8" fill="#44474f" stroke="#ffffff33" />
      <text y="4.4" fontSize="12.5" textAnchor="middle">
        {children}
      </text>
    </>
  )
}

function way(time: number, start: number) {
  return (onServer - inBrowser) * moves(time, start)
}

/** From the page until your function has it */
function isCalling(time: number) {
  return glide((time - 0.55) / 0.3) - glide((time - RUNS) / 0.2)
}

function runs(time: number) {
  return { opacity: pulse(time, RUNS, ANSWERS) }
}
