export { Tour }

import React, { type ReactNode, useRef } from 'react'
import { useReducedMotion } from '../../../components/Picture/play'
import { useArrows } from '../../index/arrows/useArrows'
import { PauseButton } from '../../index/film/PauseButton'
import { glide } from '../../index/film/time'
import { useTime } from '../../index/film/useTime'
import { Code } from './Code'
import { Results } from './Results'
import { examples } from './examples'
import '../../index/film/film.css'
import '../../index/how/how.css'
import './tour.css'

/** How long each example is there, in seconds */
const DURATION = 9
/** How long one example takes to become the next one */
const CHANGE = 0.5
/** When an example has shown everything */
const STILL = 6.4

/** One example after the other: the code on both sides, and what comes out of it */
function Tour() {
  const ref = useRef<HTMLDivElement>(null)
  const reducedMotion = useReducedMotion()
  const length = DURATION * examples.length
  const { time, setTime, isPaused, toggle } = useTime(ref, { reducedMotion, start: CHANGE, still: STILL, length })
  const current = Math.floor(time / DURATION)
  const local = time - current * DURATION
  const { name, browser, server, signals } = examples[current]
  const shown = glide(local / CHANGE) - glide((local - DURATION + CHANGE) / CHANGE)
  useArrows(ref, local, signals)

  const show = (index: number) => {
    let moment = 0
    if (isPaused) moment = STILL
    setTime(index * DURATION + moment)
  }
  return (
    <div className="film how-film tour">
      <p className="tour-name" style={{ opacity: shown }}>
        {name}
      </p>
      <div ref={ref} className="film-picture">
        <div className="screens how">
          <Side name="In the browser" file="App.ts" shown={shown}>
            <Code {...browser} time={local} />
            <Results name={name} side="browser" time={local} />
          </Side>
          <Side name="On your server" file="App.telefunc.ts" shown={shown}>
            <Code {...server} time={local} />
            <Results name={name} side="server" time={local} />
          </Side>
        </div>
      </div>
      <div className="tour-player">
        {examples.map((example, i) => (
          <button
            key={example.name}
            type="button"
            aria-label={example.name}
            title={example.name}
            aria-pressed={i === current}
            onClick={() => show(i)}
          >
            <i>{i === current && <i style={{ transform: `scaleX(${local / DURATION})` }} />}</i>
          </button>
        ))}
        <PauseButton isPaused={isPaused} onClick={toggle} />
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
