export { HowItWorks }

import React, { type ReactNode, useEffect, useRef, useState } from 'react'
import { Arrows } from '../film/Arrows'
import { PauseButton } from '../film/PauseButton'
import { useTime } from '../film/useTime'
import { Browser, Server } from './Code'
import { Results } from './Results'
import { LENGTH, STILL, getScene } from './story'
import './how.css'

function HowItWorks() {
  const ref = useRef<HTMLDivElement>(null)
  const { time, isPaused, toggle } = useTime(ref, { start: 0, still: STILL, length: LENGTH })
  const [ready, setReady] = useState(false)
  useEffect(() => setReady(true), [])

  let moment = STILL
  if (ready) moment = time
  const scene = getScene(moment)
  return (
    <div className="film how-film">
      <div ref={ref} className="film-picture">
        <Arrows time={scene.time} signals={scene.signals} />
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
