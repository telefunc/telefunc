export { Features }

import React, { useRef } from 'react'
import { sendSignal } from './signal/signal'

const features = [
  {
    name: 'Live queries',
    text: 'Every open page follows your database.',
    href: '/live',
  },
  {
    name: 'Rooms',
    text: 'Chat, live cursors, voice and games, with everyone in one place.',
    href: '/room',
  },
  {
    name: 'Shared documents',
    text: 'Several people write in one text, and no change gets lost.',
    href: '/yjs',
  },
  {
    name: 'Streams',
    text: 'Show an AI answer or a report while it’s being made.',
    href: '/stream',
  },
  {
    name: 'Channels',
    text: 'An open line between browser and server, in both directions.',
    href: '/channel',
  },
  {
    name: 'Files',
    text: 'Upload and download large files, and show the progress.',
    href: '/file-upload',
  },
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
