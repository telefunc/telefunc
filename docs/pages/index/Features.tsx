export { Features }

import React, { useRef } from 'react'
import { sendSignal } from './signal/signal'

const features = [
  { name: 'Live data', text: 'When something changes in your database, everyone sees it.', href: '/live' },
  { name: 'Presence', text: 'Show who’s online, where they’re pointing and what they’re doing.', href: '/room' },
  { name: 'Shared documents', text: 'People write in the same text at the same time.', href: '/yjs' },
  { name: 'AI answers', text: 'Show each word as soon as it’s written.', href: '/stream' },
  { name: 'Files', text: 'Send files both ways, and show the progress.', href: '/file-upload' },
]

function Features() {
  return (
    <ul className="features">
      {features.map((feature) => (
        <Feature key={feature.name} {...feature} />
      ))}
    </ul>
  )
}

/** Resting the mouse on a row sends a signal along it */
function Feature({ name, text, href }: { name: string; text: string; href: string }) {
  const start = useRef<HTMLElement>(null)
  const end = useRef<HTMLSpanElement>(null)
  const timer = useRef<ReturnType<typeof setTimeout>>(undefined)
  const light = () => {
    if (!start.current || !end.current) return
    sendSignal(start.current, end.current)
  }
  const onPointerEnter = (event: React.PointerEvent) => {
    if (event.pointerType === 'mouse') timer.current = setTimeout(light, 150)
  }
  const onPointerLeave = () => clearTimeout(timer.current)
  return (
    <li>
      <a href={href} onPointerEnter={onPointerEnter} onPointerLeave={onPointerLeave}>
        <strong ref={start}>{name}</strong>
        <span className="feature-text">{text}</span>
        <span ref={end} className="feature-arrow" aria-hidden="true" />
      </a>
    </li>
  )
}
