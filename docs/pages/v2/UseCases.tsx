export { UseCases }

import React, { useEffect, useRef } from 'react'
import { useReducedMotion } from '../../components/Picture/play'
import { clips } from './clips'
import { playMostVisible } from './playMostVisible'

const themes: ('light' | 'dark')[] = ['light', 'dark']
const useCases = [
  {
    name: 'Live data',
    text: 'A row changes in the database, and every screen shows it.',
    packageName: '@telefunc/live',
    href: '/live',
    clip: clips.board,
    alt: 'A kanban board',
  },
  {
    name: 'Multiplayer',
    text: 'Everyone in the room sees a line while it’s drawn.',
    packageName: '@telefunc/room',
    href: '/room',
    clip: clips.drawing,
    alt: 'A drawing game',
  },
  {
    name: 'Shared editing',
    text: 'Words appear on every screen as they’re typed.',
    packageName: '@telefunc/yjs',
    href: '/yjs',
    clip: clips.editor,
    alt: 'A text editor',
  },
]

function UseCases() {
  const ref = useRef<HTMLDivElement>(null)
  const reducedMotion = useReducedMotion()
  useEffect(() => {
    if (ref.current && reducedMotion === false) return playMostVisible(ref.current)
  }, [reducedMotion])

  return (
    <div ref={ref} className="v2-cases">
      {useCases.map(({ name, text, packageName, href, clip, alt }) => (
        <article key={name}>
          <header className="v2-caption">
            <h3>{name}</h3>
            <p>{text}</p>
            <small>
              Powered by{' '}
              <a href={href}>
                <code>{packageName}</code>
              </a>
            </small>
          </header>
          <div className="v2-clip">
            {themes.map((theme) => (
              <div key={theme} className={`${theme}-only`}>
                <img src={clip[theme].image} alt={alt} loading="lazy" />
                <video src={clip[theme].video} preload="none" muted playsInline loop />
              </div>
            ))}
          </div>
        </article>
      ))}
    </div>
  )
}
