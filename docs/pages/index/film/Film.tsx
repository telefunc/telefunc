export { Film }

import React, { useRef, useState } from 'react'
import { Arrows } from './Arrows'
import { Screen } from './Screen'
import { BEN, MIA } from './scene'
import { LENGTH, START, STILL, getFilmScene, getLight, signals } from './story'
import { useHand } from './useHand'
import { useTime } from './useTime'
import './film.css'

const DESCRIPTION =
  'Two people use one app at the same time. A card that one of them moves also moves on the other one’s screen, and what one writes shows up for the other.'

/** Two people in one app. It plays by itself, until a visitor takes something into their hand. */
function Film() {
  const ref = useRef<HTMLDivElement>(null)
  const [isPaused, setIsPaused] = useState(false)
  const [isInHand, setIsInHand] = useState(false)
  const [time, setTime] = useTime(ref, { start: START, still: STILL, length: LENGTH, isPaused: isPaused || isInHand })
  const { hand, actions, onPointerEnter, onPointerLeave } = useHand({
    begin: () => {
      setIsInHand(true)
      return { time, scenes: [getFilmScene(time, BEN), getFilmScene(time, MIA)] }
    },
    end: () => {
      setIsInHand(false)
      setTime(0)
    },
  })
  const getScene = hand?.getScene.bind(hand) ?? getFilmScene.bind(null, time)
  let action = 'Pause'
  if (isPaused) action = 'Play'
  return (
    <section className="film" aria-label={DESCRIPTION} onPointerEnter={onPointerEnter} onPointerLeave={onPointerLeave}>
      <div ref={ref} className="film-picture" aria-hidden="true">
        <Arrows time={hand?.time ?? time} signals={hand?.signals ?? signals} />
        <div className="screens" style={{ opacity: getLight(time) }}>
          <Screen scene={getScene(BEN)} actions={actions} />
          <Screen scene={getScene(MIA)} actions={actions} />
        </div>
      </div>
      <button
        type="button"
        className="film-pause"
        data-paused={isPaused}
        aria-label={action}
        onClick={() => setIsPaused(!isPaused)}
      />
    </section>
  )
}
