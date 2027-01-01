export { HowItWorks }

import React, { type ReactNode, useRef } from 'react'
import { useReducedMotion } from '../../../components/Picture/play'
import { useArrows } from '../arrows/useArrows'
import { PauseButton } from '../film/PauseButton'
import { useTime } from '../film/useTime'
import { Browser, Server } from './Code'
import { Results } from './Results'
import { DURATION, EXAMPLES, STILL, getScene } from './story'
import '../film/film.css'
import './how.css'

/** @param seconds How long each example is there */
function HowItWorks({ seconds = DURATION }: { seconds?: number }) {
  const reducedMotion = useReducedMotion()
  const ref = useRef<HTMLDivElement>(null)
  const { time, isPaused, toggle } = useTime(ref, { reducedMotion, start: 0, still: STILL, length: EXAMPLES * seconds })
  const ready = reducedMotion !== undefined

  let moment = STILL
  if (ready) moment = time
  const scene = getScene(moment, seconds)
  useArrows(ref, scene.time, scene.signals)
  return (
    <div className="film how-film">
      <div ref={ref} className="film-picture">
        <div className="screens how">
          <Side name="In the browser" file="App.ts">
            <Browser {...scene} />
            <Results scene={scene} side="browser" />
          </Side>
          <Side name="On your server" file="App.telefunc.ts">
            <Server {...scene} />
            <Results scene={scene} side="server" />
          </Side>
        </div>
      </div>
      {ready && <PauseButton isPaused={isPaused} onClick={toggle} />}
    </div>
  )
}

function Side({ name, file, children }: { name: string; file: string; children: ReactNode }) {
  return (
    <div className="screen">
      <div className="screen-bar">
        <strong>{name}</strong>
        <em>{file}</em>
      </div>
      <div className="screen-body">{children}</div>
    </div>
  )
}
