export { Screencasts }

import React, { useEffect, useRef } from 'react'
import { demos } from '../../../components/LiveDemo/demos'

const apps = [demos.whiteboard, demos.kanban, demos.drawingGame, demos.pairProgramming]
const themes: ('light' | 'dark')[] = ['light', 'dark']

const AV1 = 'video/mp4; codecs="av01.0.09M.10"'
/** Safari plays AV1 only where the chip decodes it. */
const HEVC = 'video/mp4; codecs="hvc1.2.4.L123.B0"'

function Screencasts() {
  const ref = useRef<HTMLUListElement>(null)
  useEffect(() => {
    if (ref.current) return playInView(ref.current)
  }, [])

  return (
    <ul ref={ref} className="screencasts">
      {apps.map((app) => (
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
                  <video
                    preload="none"
                    muted
                    playsInline
                    loop
                    onPlaying={(event) => {
                      event.currentTarget.style.opacity = '1'
                    }}
                  >
                    <source src={app.video[theme].av1} type={AV1} />
                    <source src={app.video[theme].hevc} type={HEVC} />
                  </video>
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
          </a>
        </li>
      ))}
    </ul>
  )
}

/** The videos of the hidden theme are never in view. */
function playInView(list: HTMLUListElement) {
  const observer = new IntersectionObserver(
    (entries) => {
      for (const { target, isIntersecting } of entries) {
        if (!(target instanceof HTMLVideoElement)) continue
        if (isIntersecting) void target.play().catch(() => {})
        else target.pause()
      }
    },
    { rootMargin: '200px 0px' },
  )
  for (const video of list.querySelectorAll('video')) observer.observe(video)
  return () => observer.disconnect()
}
