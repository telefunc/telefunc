export { Screencasts }

import React, { useEffect, useRef, useState } from 'react'
import { demos } from '../../../components/LiveDemo/demos'

const apps = [demos.whiteboard, demos.kanban, demos.drawingGame, demos.pairProgramming]
const themes: ('light' | 'dark')[] = ['light', 'dark']

function Screencasts() {
  const ref = useRef<HTMLUListElement>(null)
  const [turn, setTurn] = useState(0)
  const visible = useVisibleVideos(ref)
  const next = visible.find((video) => Number(video.dataset.index) >= turn) ?? visible[0]

  useEffect(() => {
    if (next === undefined) return
    void next.play().catch(() => {})
    return () => next.pause()
  }, [next])

  return (
    <ul ref={ref} className="screencasts">
      {apps.map((app, i) => (
        <li key={app.name}>
          <a href={app.url} target="_blank" rel="noopener" onPointerEnter={() => setTurn(i)} onFocus={() => setTurn(i)}>
            <div className="screencast">
              {themes.map((theme) => (
                <div className={`${theme}-only`} key={theme}>
                  <img
                    src={app.poster[theme]}
                    alt={`Two people use the ${app.name.toLowerCase()} at the same time`}
                    loading="lazy"
                  />
                  <video
                    data-index={i}
                    src={app.video[theme]}
                    preload="none"
                    muted
                    playsInline
                    loop={visible.length === 1}
                    onPlaying={(event) => {
                      event.currentTarget.style.opacity = '1'
                    }}
                    onEnded={(event) => {
                      event.currentTarget.style.opacity = '0'
                      setTurn(i + 1)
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

/** Keep the clips in page order, skipping the hidden theme. */
function useVisibleVideos(ref: React.RefObject<HTMLUListElement | null>) {
  const [visible, setVisible] = useState<HTMLVideoElement[]>([])
  useEffect(() => {
    const videos = Array.from(ref.current?.querySelectorAll('video') ?? [])
    const inView = new Set<Element>()
    const observer = new IntersectionObserver(
      (entries) => {
        for (const { target, intersectionRatio } of entries) {
          if (intersectionRatio >= 0.35) inView.add(target)
          else inView.delete(target)
        }
        setVisible(videos.filter((video) => inView.has(video)))
      },
      { threshold: 0.35 },
    )
    for (const video of videos) observer.observe(video)
    return () => observer.disconnect()
  }, [])

  return visible
}
