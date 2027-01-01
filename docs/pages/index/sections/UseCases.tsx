export { UseCases }

import React, { useEffect, useRef } from 'react'
import { demos } from '../../../components/LiveDemo/demos'
import { playCalmly } from './playCalmly'

const themes: ('light' | 'dark')[] = ['light', 'dark']
/** `restAt`: when its video shows what the two people have done, in seconds */
const useCases = [
  { app: demos.whiteboard, poweredBy: '@telefunc/room', restAt: 6.5 },
  { app: demos.kanban, poweredBy: '@telefunc/live', restAt: 9.85 },
  { app: demos.drawingGame, poweredBy: '@telefunc/room', restAt: 8.3 },
  { app: demos.pairProgramming, poweredBy: '@telefunc/yjs', restAt: 7.1 },
]

function UseCases() {
  const ref = useRef<HTMLUListElement>(null)
  useEffect(() => {
    if (ref.current) return playCalmly(ref.current)
  }, [])

  return (
    <ul ref={ref} className="use-cases">
      {useCases.map(({ app, poweredBy, restAt }) => (
        <li key={app.name}>
          <a href={app.url} target="_blank" rel="noopener">
            <div className="screencast">
              {themes.map((theme) => (
                <div className={`${theme}-only`} key={theme}>
                  <img
                    src={app.poster[theme]}
                    alt={`Two people use the ${app.name.toLowerCase()} at the same time`}
                    loading="lazy"
                  />
                  <video src={app.video[theme]} data-rest-at={restAt} preload="none" muted playsInline loop />
                </div>
              ))}
            </div>
            <strong>{app.name}</strong>
            <span>
              Play live demo
              <svg viewBox="0 0 16 16" aria-hidden="true">
                <path d="M3 13 13 3M4 3h9v9" />
              </svg>
            </span>
            <small>
              Powered by <code className="package">{poweredBy}</code>
            </small>
          </a>
        </li>
      ))}
    </ul>
  )
}
