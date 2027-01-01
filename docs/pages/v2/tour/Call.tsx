export { Call }

import React from 'react'
import { glide, lerp } from '../../index/film/time'
import { speech, TRAVEL } from './examples'

/** How long a syllable is, in seconds */
const SYLLABLE = 0.22

/** From 0 to 1: how loud someone is, as the browser hears it. It swells while they talk, and a little with each syllable. */
function getLoudness(name: string, time: number) {
  // What you say starts in the browser, and what the AI says comes from the server
  const heard = time - TRAVEL * Number(name === 'AI')
  const talks = speech
    .filter(({ person }) => person === name)
    .map(({ from, to }) => glide((heard - from + 0.1) / 0.3) - glide((heard - to + 0.1) / 0.5))
  const syllable = 0.5 + 0.5 * Math.sin((2 * Math.PI * heard) / SYLLABLE / 2)
  return Math.max(0, ...talks) * (0.72 + 0.28 * syllable)
}

/** Where the waves run, from one circle to the other */
const WAVES = { from: 56, to: 304 }
const POINTS = 90

/** A wave that ends softly at both circles. `back` is -1 where it runs to the left. */
function getWave(time: number, back: number, size: number, shift: number) {
  const points = Array.from({ length: POINTS + 1 }, (_, i) => {
    const place = i / POINTS
    const side = 2 * place - 1
    const ends = (1 - side * side) ** 2
    const run = 2 * Math.PI * (3.1 * place - back * 1.5 * time) + shift
    const swing = Math.sin(run) * (0.72 + 0.28 * Math.sin(0.43 * run + 1.3 * shift))
    return `${lerp(WAVES.from, WAVES.to, place).toFixed(1)} ${(63 - size * ends * swing).toFixed(2)}`
  })
  return `M${points.join('L')}`
}

/** From the front to the back: how high, how far behind, how wide and how strong */
const LINES = [
  { height: 1, shift: 0, width: 3, opacity: 1 },
  { height: 0.78, shift: 0.5, width: 1.6, opacity: 0.55 },
  { height: 0.55, shift: 1.05, width: 1.4, opacity: 0.36 },
  { height: 0.3, shift: 1.7, width: 1.2, opacity: 0.24 },
]
const GLOW = [22, 13, 7]

const voices = [
  { name: 'Ben', color: '#7db8ff', x: 25, back: 1, Icon: Microphone },
  { name: 'AI', color: '#ffe21a', x: 335, back: -1, Icon: Spark },
]

function Microphone() {
  return (
    <g fill="#141517" stroke="#141517" strokeWidth="2.6">
      <rect x="-5" y="-14" width="10" height="17" rx="5" stroke="none" />
      <path d="M-10 -2.5a10 10 0 0 0 20 0M0 7.5V13" fill="none" />
    </g>
  )
}

/** What an AI says */
function Spark() {
  return <path d="M0 -13Q1 -1 12 0Q1 1 0 13Q-1 1 -12 0Q-1 -1 0 -13Z" />
}

/** Your voice runs to the AI and its voice to you, through each other while both talk */
function Call({ time }: { time: number }) {
  return (
    <g style={{ opacity: glide((time - 1.1) / 0.5) }}>
      {voices.map((voice) => (
        <Voice key={voice.name} {...voice} time={time} />
      ))}
    </g>
  )
}

function Voice({ name, color, x, back, Icon, time }: (typeof voices)[number] & { time: number }) {
  const loudness = getLoudness(name, time)
  const size = 2 + 50 * loudness
  const id = `tour-voice-${name}`
  const front = getWave(time, back, size, 0)
  return (
    <>
      <linearGradient id={id} gradientUnits="userSpaceOnUse" x1={WAVES.from} x2={WAVES.to} y1="0" y2="0">
        <stop offset="0" stopColor={color} stopOpacity="0" />
        <stop offset="0.16" stopColor={color} />
        <stop offset="0.84" stopColor={color} />
        <stop offset="1" stopColor={color} stopOpacity="0" />
      </linearGradient>
      <g className="tour-voice" fill="none" stroke={`url(#${id})`} opacity={0.35 + 0.65 * Math.min(1, 2 * loudness)}>
        {GLOW.map((width) => (
          <path key={width} d={front} strokeWidth={width} opacity={0.07 * loudness} />
        ))}
        {LINES.map(({ height, shift, width, opacity }) => (
          <path key={shift} d={getWave(time, back, size * height, shift)} strokeWidth={width} opacity={opacity} />
        ))}
      </g>
      <g transform={`translate(${x} 63)`} fill={color}>
        <circle r={24 + 7 * loudness} opacity={0.22 * loudness} />
        <circle r="24" />
        <g transform="scale(0.95)" fill="#141517">
          <Icon />
        </g>
      </g>
    </>
  )
}

const SIZE = 12
