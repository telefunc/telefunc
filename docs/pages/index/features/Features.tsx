export { Features }

import React, { useEffect, useRef, useState } from 'react'
import { Cursor } from '../demo/Cursor'
import { useActive } from '../useActive'
import './features.css'

const features = [
  {
    title: 'Live data.',
    text: 'When something changes in your database, everyone sees it. Nobody has to refresh.',
    href: '/live',
    Visual: LiveData,
  },
  {
    title: 'Presence.',
    text: 'Show who’s online, where they’re pointing and what they’re doing.',
    href: '/room',
    Visual: Presence,
  },
  {
    title: 'Shared documents.',
    text: 'People write in the same text at the same time.',
    href: '/yjs',
    Visual: SharedDocument,
  },
  {
    title: 'AI answers.',
    text: 'Show each word as soon as it’s written.',
    href: '/stream',
    Visual: Answer,
  },
  {
    title: 'Files.',
    text: 'Send files both ways, with a plain function.',
    href: '/file-upload',
    Visual: Files,
  },
]

function Features() {
  return (
    <ul className="features">
      {features.map(({ title, text, href, Visual }) => (
        <li key={href} className="feature" onPointerMove={followPointer}>
          <div className="feature-visual">
            <Visual />
          </div>
          <h3>
            <a href={href}>{title}</a> <span>{text}</span>
          </h3>
        </li>
      ))}
    </ul>
  )
}

/** The tile's border is brighter near the pointer */
function followPointer(event: React.PointerEvent<HTMLElement>) {
  const { left, top } = event.currentTarget.getBoundingClientRect()
  event.currentTarget.style.setProperty('--pointer-x', `${event.clientX - left}px`)
  event.currentTarget.style.setProperty('--pointer-y', `${event.clientY - top}px`)
}

/** Calls `onTick` while the element is on screen */
function useTicks(ref: React.RefObject<Element | null>, ms: number, onTick: () => void) {
  const isActive = useActive(ref)
  const latest = useRef(onTick)
  latest.current = onTick
  useEffect(() => {
    if (!isActive) return
    const timer = setInterval(() => latest.current(), ms)
    return () => clearInterval(timer)
  }, [isActive, ms])
}

const startOrders = [38, 52, 44, 61, 49, 70, 58, 74, 66, 82, 71, 90]

function LiveData() {
  const ref = useRef<HTMLDivElement>(null)
  const [orders, setOrders] = useState({ count: 0, bars: startOrders })
  useTicks(ref, 1500, () => {
    setOrders(({ count, bars }) => {
      const next = 40 + ((count * 37 + 23) % 56)
      return { count: count + 1, bars: [...bars.slice(1), next] }
    })
  })
  const { count, bars } = orders
  return (
    <div ref={ref} className="orders">
      <div className="orders-total">
        <span>Orders today</span>
        <strong key={count}>{(1284 + count).toLocaleString('en-US')}</strong>
      </div>
      <div className="orders-bars" aria-hidden="true">
        {bars.map((height, i) => (
          <span key={count + i} style={{ '--height': height / 100 } as React.CSSProperties} />
        ))}
      </div>
    </div>
  )
}

const visitors = [
  {
    person: 'teammate',
    name: 'Teammate',
    status: ['Editing the title', 'Editing the prices', 'Typing…', 'Reading'],
    x: [0.08, 0.44, 0.3, 0.12],
    y: [0.16, 0.3, 0.62, 0.42],
  },
  {
    person: 'client',
    name: 'Client',
    status: ['Reading', 'Reading', 'Leaving a comment', 'Typing…'],
    x: [0.42, 0.3, 0.52, 0.4],
    y: [0.66, 0.46, 0.2, 0.72],
  },
]

function Presence() {
  const ref = useRef<HTMLDivElement>(null)
  const [step, setStep] = useState(0)
  const [pointer, setPointer] = useState<{ x: number; y: number } | null>(null)
  useTicks(ref, 1700, () => setStep(step + 1))
  const follow = (event: React.PointerEvent) => {
    const { left, top, width, height } = event.currentTarget.getBoundingClientRect()
    setPointer({ x: (event.clientX - left) / width, y: (event.clientY - top) / height })
  }
  return (
    <div ref={ref} className="presence" onPointerMove={follow} onPointerLeave={() => setPointer(null)}>
      <ul className="presence-list">
        {visitors.map(({ person, name, status }) => (
          <li key={person} data-person={person}>
            <strong>{name}</strong>
            {status[step % status.length]}
          </li>
        ))}
      </ul>
      {visitors.map(({ person, x, y }) => (
        <Cursor
          key={person}
          person={person}
          position={{ x: x[step % x.length], y: y[step % y.length], isScripted: true }}
        />
      ))}
      {pointer && <Cursor person="you" position={{ ...pointer, isScripted: false }} />}
    </div>
  )
}

const writers = [
  { person: 'you', text: 'The new version goes out on Thursday.' },
  { person: 'teammate', text: 'I’ll update the release notes and the pricing page.' },
]
const longest = Math.max(...writers.map(({ text }) => text.length))

function SharedDocument() {
  const ref = useRef<HTMLDivElement>(null)
  const [length, setLength] = useState(18)
  useTicks(ref, 90, () => setLength((before) => (before + 1) % (longest + 30)))
  return (
    <div ref={ref} className="document">
      <strong>Launch plan</strong>
      {writers.map(({ person, text }) => (
        <p key={person} data-person={person}>
          {text.slice(0, length)}
          <span className="document-caret" />
        </p>
      ))}
    </div>
  )
}

const answer = 'Three things came up most:\n1. Exporting invoices\n2. A faster search\n3. Signing in on Safari'
const words = answer.split(' ')

function Answer() {
  const ref = useRef<HTMLDivElement>(null)
  const [count, setCount] = useState(9)
  useTicks(ref, 130, () => setCount((before) => (before + 1) % (words.length + 20)))
  return (
    <div ref={ref} className="answer">
      <p className="answer-question">What did customers ask for this week?</p>
      <p className="answer-text">{words.slice(0, count).join(' ')}</p>
    </div>
  )
}

const files = [
  { name: 'invoice.pdf', delay: 0 },
  { name: 'product-video.mp4', delay: 45 },
  { name: 'customers.csv', delay: 20 },
]

function Files() {
  const ref = useRef<HTMLDivElement>(null)
  const [time, setTime] = useState(80)
  useTicks(ref, 60, () => setTime((before) => (before + 1) % 200))
  return (
    <div ref={ref} className="files">
      {files.map(({ name, delay }) => (
        <File key={name} name={name} progress={Math.max(0, Math.min(100, time - delay))} />
      ))}
    </div>
  )
}

function File({ name, progress }: { name: string; progress: number }) {
  return (
    <div className="file">
      <div>
        <span>{name}</span>
        <span>
          {progress < 100 && `${progress}%`}
          {progress === 100 && 'Done'}
        </span>
      </div>
      <span className="file-bar" style={{ '--progress': progress / 100 } as React.CSSProperties} />
    </div>
  )
}
