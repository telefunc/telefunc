export { Screencasts }

import React, { useEffect, useRef } from 'react'
import { demos } from '../../../components/LiveDemo/demos'

const apps = [demos.whiteboard, demos.kanban, demos.drawingGame, demos.pairProgramming]
const themes: ('light' | 'dark')[] = ['light', 'dark']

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
                    src={app.video[theme]}
                    preload="none"
                    muted
                    playsInline
                    loop
                    onPlaying={(event) => {
                      event.currentTarget.style.opacity = '1'
                    }}
                  />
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

/** Each video plays while it's in view, and loads a bit before. Those of the hidden theme are never in view. */
function playInView(list: HTMLUListElement) {
  const near = watch('200px', (video, isNear) => {
    if (isNear) video.preload = 'auto'
  })
  const inView = watch('0px', (video, isInView) => {
    if (isInView) void video.play().catch(() => {})
    else video.pause()
  })
  for (const video of list.querySelectorAll('video')) {
    near.observe(video)
    inView.observe(video)
  }
  return () => {
    near.disconnect()
    inView.disconnect()
  }
}

function watch(margin: string, update: (video: HTMLVideoElement, isInside: boolean) => void) {
  const observer = (entries: IntersectionObserverEntry[]) => {
    for (const { target, isIntersecting } of entries) {
      if (target instanceof HTMLVideoElement) update(target, isIntersecting)
    }
  }
  return new IntersectionObserver(observer, { rootMargin: `${margin} 0px` })
}
