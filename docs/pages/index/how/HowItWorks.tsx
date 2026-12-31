export { HowItWorks }

import React, { type ReactNode, useRef } from 'react'
import { Arrows } from '../film/Arrows'
import type { Signal } from '../film/field'
import { PauseButton } from '../film/PauseButton'
import { clamp, glide, spring } from '../film/time'
import { useTime } from '../film/useTime'
import './how.css'

const LENGTH = 8
const STILL = 5
const LINE = 27
const FIRST_LINE = 20

/** When each line runs, in seconds. The call goes to the server, and its answer comes back. */
const CALLED = 0.8
const RUNS = 1.6
const READS = 2.1
const ANSWERED = 3
const SHOWN = 3.35

const todos = ['Reply to Maria', 'Order new chairs', 'Send the invoice']
const signals: Signal[] = [
  { at: CALLED + 0.15, from: 0, place: { w: 0.5, x: 0, y: FIRST_LINE + 2.5 * LINE }, reach: 80 },
  // Each row goes to the browser by itself
  ...todos.map((_, i): Signal => ({ at: getLeaving(i), from: 1, place: { w: 0.5, x: 0, y: 176 + 41 * i }, reach: 20 })),
]

/** One call, from the browser to the server and back */
function HowItWorks() {
  const ref = useRef<HTMLDivElement>(null)
  const { time, isPaused, toggle } = useTime(ref, { start: 0, still: STILL, length: LENGTH })
  const light = Math.min(1, clamp((LENGTH - time) / 0.5))
  return (
    <div className="film">
      <div ref={ref} className="film-picture">
        <Arrows time={time} signals={signals} />
        <div className="screens how">
          <Side name="In the browser" file="Todos.tsx">
            <Line>
              <b>import</b> {'{ onLoad }'} <b>from</b> <q>'./Todos.telefunc'</q>
            </Line>
            <Line />
            <Line glow={getGlow(time, CALLED, SHOWN) * light}>
              <b>const</b> todos = <b>await</b> <u>onLoad</u>()
            </Line>
            <ul className="page-rows">
              {todos.map((todo, i) => {
                const shown = spring(time - getLeaving(i) - 0.2, 13) * light
                return (
                  <li key={todo} style={{ opacity: shown, transform: `translateX(${28 * (1 - shown)}px)` }}>
                    {todo}
                  </li>
                )
              })}
            </ul>
          </Side>
          <Side name="On your server" file="Todos.telefunc.ts">
            <Line glow={getGlow(time, RUNS, ANSWERED) * 0.5}>
              <b>export async function</b> <u>onLoad</u>() {'{'}
            </Line>
            <Line glow={getGlow(time, READS, ANSWERED)}>
              {'  '}
              <b>return await</b> db.<u>select</u>().<u>from</u>(todos)
            </Line>
            <Line>{'}'}</Line>
            <ul className="database-rows">
              {todos.map((todo, i) => (
                <li
                  key={todo}
                  style={{ ['--glow' as string]: getGlow(time, READS + 0.15 + 0.12 * i, getLeaving(i)).toFixed(3) }}
                >
                  <span>{i + 1}</span>
                  {todo}
                </li>
              ))}
            </ul>
          </Side>
        </div>
      </div>
      <PauseButton isPaused={isPaused} onClick={toggle} />
    </div>
  )
}

function Side({ name, file, children }: { name: string; file: string; children: ReactNode }) {
  return (
    <div className="screen code-side">
      <div className="screen-bar">
        <strong>{name}</strong>
        <em>{file}</em>
      </div>
      <div className="screen-body">{children}</div>
    </div>
  )
}

function Line({ glow = 0, children }: { glow?: number; children?: ReactNode }) {
  return (
    <code className="code-line" style={{ ['--glow' as string]: glow.toFixed(3) }}>
      {children}
    </code>
  )
}

/** Light on what runs between two moments */
function getGlow(time: number, from: number, to: number) {
  return glide((time - from) / 0.25) - glide((time - to) / 0.6)
}

/** When a row leaves the database */
function getLeaving(i: number) {
  return ANSWERED + 0.16 * i
}
