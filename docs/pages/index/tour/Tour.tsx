export { Tour }

import React, { type ReactNode, useRef } from 'react'
import { useArrows } from '../arrows/useArrows'
import { glide } from '../time'
import { Code } from './Code'
import { Lines } from './Lines'
import { PauseButton } from './PauseButton'
import { Results } from './Results'
import { Switch } from './Switch'
import { examples, records } from './examples'
import { useTime } from './useTime'
import './tour.css'

/** How long each example is there, in seconds */
const DURATION = 9
/** How long one example takes to become the next one */
const CHANGE = 0.5
/** When an example has shown everything */
const STILL = 6.4

const names = examples.map(({ name }) => name)

/** One example after the other: the code on both sides, and what comes out of it */
function Tour() {
  const ref = useRef<HTMLDivElement>(null)
  const length = DURATION * examples.length
  const { time, setTime, isPaused, toggle } = useTime(ref, { start: CHANGE, still: STILL, length })
  const current = Math.floor(time / DURATION)
  const local = time - current * DURATION
  const { name, outcome, browser, server, signals } = examples[current]
  const shown = glide(local / CHANGE) - glide((local - DURATION + CHANGE) / CHANGE)
  useArrows(ref, local, signals)

  const show = (index: number) => {
    let moment = 0
    if (isPaused) moment = STILL
    setTime(index * DURATION + moment)
  }
  return (
    <div className="tour">
      <div className="tour-top">
        <Switch names={names} current={current} progress={local / DURATION} onSelect={show} />
        <PauseButton isPaused={isPaused} onClick={toggle} />
      </div>
      <div ref={ref} className="tour-picture">
        <div className="screens">
          <Side name="In the browser" file="App.ts" shown={shown}>
            <Code {...browser} time={local} />
            <Results name={name} outcome={outcome} time={local} />
          </Side>
          <Side name="On your server" file="App.telefunc.ts" shown={shown}>
            <Code {...server} time={local} />
            <Lines lines={records[name]} time={local} />
          </Side>
        </div>
      </div>
    </div>
  )
}

function Side({ name, file, shown, children }: { name: string; file: string; shown: number; children: ReactNode }) {
  return (
    <div className="screen">
      <div className="screen-bar">
        <strong>{name}</strong>
        <em>{file}</em>
      </div>
      <div className="screen-body">
        <div style={{ opacity: shown }}>{children}</div>
      </div>
    </div>
  )
}
