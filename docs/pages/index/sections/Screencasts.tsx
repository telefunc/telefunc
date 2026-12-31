export { Screencasts }

import React, { type RefObject, useEffect, useRef, useState } from 'react'
import { type Demo, demos } from '../../../components/LiveDemo/demos'
import { useActive } from '../useActive'

const apps = [demos.whiteboard, demos.kanban, demos.drawingGame, demos.pairProgramming]
const themes = ['light', 'dark'] as const

/** They play one after the other. The one that the visitor points at is next. */
function Screencasts() {
  const ref = useRef<HTMLUListElement>(null)
  const visible = useVisibleChildren(ref)
  const [turn, setTurn] = useState(0)
  const playing = apps.map((_, i) => (turn + i) % apps.length).find((i) => visible.has(i))
  return (
    <ul ref={ref} className="screencasts">
      {apps.map((app, i) => (
        <li key={app.name}>
          <a href={app.url} target="_blank" rel="noopener" onPointerEnter={() => setTurn(i)}>
            <div className="screencast">
              {themes.map((theme) => (
                <Clip
                  key={theme}
                  app={app}
                  theme={theme}
                  isPlaying={playing === i}
                  turn={turn}
                  onEnd={() => setTurn(turn + 1)}
                />
              ))}
            </div>
            <strong>{app.name}</strong>
            <span>Play with the live demo</span>
          </a>
        </li>
      ))}
    </ul>
  )
}

type ClipProps = { app: Demo; theme: 'light' | 'dark'; isPlaying: boolean; turn: number; onEnd: () => void }
/** Two people use the app. The browser loads neither the other theme's picture nor its video. */
function Clip({ app: { name, poster, video }, theme, isPlaying, turn, onEnd }: ClipProps) {
  const ref = useRef<HTMLVideoElement>(null)
  const isActive = useActive(ref)

  useEffect(() => {
    const isStill = matchMedia('(prefers-reduced-motion: reduce)').matches
    if (isActive && isPlaying && isStill === false) void ref.current?.play().catch(() => {})
    else ref.current?.pause()
  }, [isActive, isPlaying, turn])

  return (
    <div className={`${theme}-only`}>
      <img src={poster[theme]} alt={`Two people use the ${name.toLowerCase()} at the same time`} loading="lazy" />
      <video ref={ref} src={video[theme]} preload="none" muted playsInline onEnded={onEnd} />
    </div>
  )
}

/** Which children of the element are on the screen */
function useVisibleChildren(ref: RefObject<Element | null>) {
  const [visible, setVisible] = useState<ReadonlySet<number>>(new Set())
  useEffect(() => {
    const children = [...(ref.current?.children ?? [])]
    const observer = new IntersectionObserver(
      (entries) => {
        setVisible((before) => {
          const next = new Set(before)
          for (const { target, isIntersecting } of entries) {
            if (isIntersecting) next.add(children.indexOf(target))
            else next.delete(children.indexOf(target))
          }
          return next
        })
      },
      { threshold: 0.6 },
    )
    for (const child of children) observer.observe(child)
    return () => observer.disconnect()
  }, [ref])
  return visible
}
