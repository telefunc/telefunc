export { Screencasts }

import React, { useEffect, useRef } from 'react'
import { type Demo, demos } from '../../../components/LiveDemo/demos'
import { useActive } from '../useActive'

const keys = ['whiteboard', 'kanban', 'drawingGame', 'pairProgramming'] as const

function Screencasts() {
  return (
    <ul className="screencasts">
      {keys.map((key) => (
        <li key={key}>
          <Screencast demo={demos[key]} />
          <h3>{demos[key].name}</h3>
          <a href={demos[key].url} target="_blank" rel="noopener">
            Play with the live demo
          </a>
        </li>
      ))}
    </ul>
  )
}

/** Plays while it's on the screen, in the page's theme */
function Screencast({ demo: { name, poster, video } }: { demo: Demo }) {
  const ref = useRef<HTMLDivElement>(null)
  const isActive = useActive(ref)

  useEffect(() => {
    const isStill = matchMedia('(prefers-reduced-motion: reduce)').matches
    for (const element of ref.current?.querySelectorAll('video') ?? []) {
      // The other theme's one isn't shown, so the browser doesn't load it
      if (isActive && isStill === false && element.checkVisibility()) void element.play().catch(() => {})
      else element.pause()
    }
  }, [isActive])

  return (
    <div
      ref={ref}
      className="screencast"
      role="img"
      aria-label={`Two people use the ${name.toLowerCase()} at the same time`}
    >
      <video className="light-only" src={video.light} poster={poster.light} preload="none" muted loop playsInline />
      <video className="dark-only" src={video.dark} poster={poster.dark} preload="none" muted loop playsInline />
    </div>
  )
}
