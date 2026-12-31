export { Film }

import React, { useRef, useState } from 'react'
import { useActive } from '../useActive'
import { Arrows } from './Arrows'
import { PauseButton } from './PauseButton'
import { Screen } from './Screen'
import { BEN, MIA } from './scene'
import { LENGTH, START, getFilmScene, signals } from './story'
import { useHand } from './useHand'
import { useTime } from './useTime'
import './film.css'

const DESCRIPTION =
  'Two people use one app at the same time. A card that one of them moves also moves on the other one’s screen, and what one writes shows up for the other.'

/** Two people in one app. It plays by itself, until a visitor takes something into their hand. */
function Film() {
  const ref = useRef<HTMLDivElement>(null)
  const isInView = useActive(ref, 0.01)
  const [isInHand, setIsInHand] = useState(false)
  const { time, setTime, isPaused, setIsPaused } = useTime(ref, {
    start: START,
    still: START,
    length: LENGTH,
    isHeld: isInHand,
  })
  const { hand, actions, letGo } = useHand({
    isInView,
    begin: () => {
      setIsInHand(true)
      return { time, scenes: [getFilmScene(time, BEN), getFilmScene(time, MIA)] }
    },
    end: (time) => {
      setIsInHand(false)
      setTime(time)
    },
  })
  const isStopped = isPaused || isInHand
  const toggle = () => {
    letGo()
    setIsPaused(!isStopped)
  }
  const getScene = hand?.getScene.bind(hand) ?? getFilmScene.bind(null, time)
  return (
    <section className="film" aria-label={DESCRIPTION}>
      <div ref={ref} className="film-picture">
        <Arrows time={hand?.time ?? time} signals={hand?.signals ?? signals} />
        <div className="screens">
          <Screen scene={getScene(BEN)} actions={actions} />
          <Screen scene={getScene(MIA)} actions={actions} isCopy />
        </div>
      </div>
      <PauseButton isPaused={isStopped} onClick={toggle} />
    </section>
  )
}
