export { Results }

import React, { type ReactNode } from 'react'
import { Check } from '../../../components/Picture/Parts'
import { Bag, FileShape } from '../../index/features/Pictures'
import { clamp, glide, lerp, spring } from '../../index/film/time'
import { day, members, messages, orders, question, speech, time as hour, TRAVEL, upload, words } from './examples'

type Side = 'browser' | 'server'
type View = { side: Side; time: number }

const results: Record<string, (view: View) => ReactNode> = {
  'Live queries': Orders,
  Rooms: Chat,
  Documents: Invitation,
  Streams: Answer,
  Channels: Talk,
  Files: Upload,
}

/** What comes out of an example on one of its two sides, as a picture */
function Results({ name, side, time }: View & { name: string }) {
  const Result = results[name]
  return (
    <svg className="tour-result" viewBox="0 0 360 128" aria-hidden="true">
      <Result side={side} time={time} />
    </svg>
  )
}

const bars = [6, 9, 7, 13, 9, 14, 12, 16]

function Orders({ side, time }: View) {
  const isNew = Math.max(...orders.slice(1).map(({ at }) => glow(time, at - 0.25, at + 0.3)))
  if (side === 'server') {
    return (
      <g transform={`translate(180 ${66 - 5 * isNew}) scale(1.55)`}>
        <Bag />
        <g transform="translate(17 19)">
          <g style={pop(isNew)}>
            <Check />
          </g>
        </g>
      </g>
    )
  }
  const seen = orders.filter(({ at }) => time >= at + TRAVEL)
  const shown = spring(time - orders[0].at - TRAVEL, 12)
  const light = Math.max(...orders.slice(1).map(({ at }) => glow(time, at + TRAVEL, at + TRAVEL + 0.5)))
  const today = seen.length * 7
  return (
    <g style={{ opacity: shown }}>
      <text x="56" y="36" fontSize="15" fill="#a4a6ab">
        Orders
      </text>
      <text x="54" y="94" fontSize="58" fontWeight="600" style={brighten(light)}>
        {seen.at(-1)?.count}
      </text>
      <g transform="translate(184 93)" fill="#5d5f66">
        {bars.map((height, i) => (
          <rect key={i} x={i * 14} y={-3.6 * height * shown} width="9" height={3.6 * height * shown} rx="2.5" />
        ))}
        <rect x="112" y={-41 - today} width="9" height={41 + today} rx="2.5" style={brighten(light)} />
      </g>
    </g>
  )
}

const colors: Record<string, string> = { Leo: '#91daae', Ben: '#91c6ff', Mia: '#cdaaff' }

function Avatar({ name, x, y, size }: { name: string; x: number; y: number; size: number }) {
  return (
    <g transform={`translate(${x} ${y})`} textAnchor="middle">
      <circle r={size} fill={colors[name]} stroke="#17181b" strokeWidth="3" />
      <text y={size * 0.34} fontSize={size} fontWeight="600" fill="#141517">
        {name[0]}
      </text>
    </g>
  )
}

function Chat({ side, time }: View) {
  const [question, answer] = messages
  if (side === 'server') {
    return members.names.map((name, i) => {
      const speaks = messages
        .filter(({ from }) => from === name)
        .map(({ at }) => glow(time, at + getDelay(name, side) - 0.2, at + getDelay(name, side) + 0.5))
      const light = Math.max(0, ...speaks)
      const x = 180 + (i - 1) * 62
      return (
        <g key={name} style={enter(time - 1 - i * 0.1)}>
          <circle cx={x} cy={64 - 4 * light} r="36" fill="var(--brand)" opacity={light} />
          <Avatar name={name} x={x} y={64 - 4 * light} size={32} />
        </g>
      )
    })
  }
  return (
    <>
      {members.names.map((name, i) => (
        <g key={name} style={enter(time - members.at - TRAVEL - i * 0.07)}>
          <Avatar name={name} x={286 + i * 22} y={30} size={14} />
        </g>
      ))}
      <g style={enter(time - question.at - TRAVEL)}>
        <rect x="22" y="10" width="158" height="44" rx="22" fill="#2d2f34" />
        <text x="101" y="38" fontSize="19" textAnchor="middle">
          {question.text}
        </text>
      </g>
      <g style={enter(time - answer.at)}>
        <rect x="232" y="72" width="106" height="44" rx="22" fill="#2f6fed" />
        <text x="285" y="100" fontSize="19" textAnchor="middle">
          {answer.text}
        </text>
      </g>
    </>
  )
}

/** What you do starts in the browser. What the others do comes from the server. */
function getDelay(name: string, side: Side) {
  const isHere = (name === 'Ben') === (side === 'browser')
  if (isHere) return 0
  return TRAVEL
}

/** Each letter of `text` with its place, and how wide what is there is */
function write(text: string, widths: number[], written: number) {
  const letters = Array.from(text).slice(0, Math.floor(written))
  return { letters: letters.join(''), width: widths.slice(0, letters.length).reduce((sum, width) => sum + width, 0) }
}

function Invitation({ side, time }: View) {
  const letters = (part: typeof day, name: string) =>
    part.text.length * clamp((time - getDelay(name, side) - part.from) / (part.to - part.from))
  const friday = write(day.text, [14, 8.5, 5, 14, 12.5, 12], letters(day, 'Mia'))
  const noon = write(hour.text, [14, 13.5, 13.5, 14], letters(hour, 'Ben'))
  return (
    <g transform="translate(17 73) scale(1.25)" fontSize="24" style={{ opacity: glide((time - 1.2) / 0.4) }}>
      <text>Meet</text>
      <g transform="translate(62 0)">
        <text>{friday.letters}</text>
        <g transform={`translate(${friday.width} 0)`}>
          <Caret name="Mia" color="#7a4ff0" y={-43} />
          <text x="11">at</text>
          <text x="39">{noon.letters}</text>
          <g transform={`translate(${39 + noon.width} 0)`}>
            <Caret name="Ben" color="#2f6fed" y={8} />
          </g>
        </g>
      </g>
    </g>
  )
}

/** `y` is where its name is */
function Caret({ name, color, y }: { name: string; color: string; y: number }) {
  return (
    <g fill={color}>
      <rect x="2" y={Math.min(y + 10, -20)} width="2.4" height="36" rx="1" />
      <rect x="2" y={y} width="37" height="20" rx="5" />
      <text x="20.5" y={y + 14.5} fontSize="12.5" fontWeight="600" textAnchor="middle" fill="#fff">
        {name}
      </text>
    </g>
  )
}

function Answer({ side, time }: View) {
  if (side === 'server') {
    return (
      <g style={{ opacity: glide((time - 1) / 0.4) }}>
        <g transform="translate(118 64) scale(2.5)">
          <Spark />
        </g>
        {words.map(({ text, at }) => (
          <text key={text} x="166" y="76" fontSize="36" fill="var(--brand)" opacity={glow(time, at - 0.22, at + 0.08)}>
            {text}
          </text>
        ))}
      </g>
    )
  }
  return (
    <>
      <rect x="220" y="6" width="120" height="40" rx="20" fill="#2d2f34" />
      <text x="280" y="31.5" fontSize="17" textAnchor="middle">
        {question}
      </text>
      {[words.slice(0, 3), words.slice(3)].map((line, i) => (
        <text key={i} x="22" y={82 + 33 * i} fontSize="28">
          {line.map(({ text, at }) => (
            <tspan
              key={text}
              fillOpacity={glide((time - at - TRAVEL) / 0.25)}
              style={brighten(glow(time, at + TRAVEL, at + TRAVEL + 0.25))}
            >
              {text}{' '}
            </tspan>
          ))}
        </text>
      ))}
    </>
  )
}

/** The part of the call that the picture shows, in seconds */
const CALL = { from: 1.4, to: 6.3 }
const MOMENTS = 48

/** How loud someone is at each moment of the call, as the browser hears it: loudest in the middle of a word */
function record(name: string) {
  const said = speech.filter(({ person }) => person === name)
  return Array.from({ length: MOMENTS }, (_, i) => {
    const at = lerp(CALL.from, CALL.to, i / MOMENTS) - getDelay(name, 'browser')
    const words = said.find(({ from, to }) => at >= from && at < to)
    if (!words) return 0
    const place = ((at - words.from) / (words.to - words.from)) * words.text.length
    const start = words.text.lastIndexOf(' ', place) + 1
    const [word] = words.text.slice(start).split(' ')
    const middle = clamp((place - start) / word.length)
    return 0.2 + 0.8 * Math.sin(Math.PI * middle) * (0.55 + 0.45 * Math.abs(Math.sin(i * 2.4)))
  })
}

/** Your voice is above the line, and the AI's below it */
const voices = [
  { name: 'Ben', color: '#91c6ff', up: -1, sound: record('Ben'), Icon: Microphone },
  { name: 'AI', color: 'var(--brand)', up: 1, sound: record('AI'), Icon: Spark },
]

function Microphone() {
  return (
    <g strokeWidth="2.2">
      <rect x="-4.5" y="-13" width="9" height="15" rx="4.5" stroke="none" />
      <path d="M-9 -2a9 9 0 0 0 18 0M0 7.5V12" fill="none" />
    </g>
  )
}

/** What an AI says */
function Spark() {
  return <path d="M0 -13Q1 -1 12 0Q1 1 0 13Q-1 1 -12 0Q-1 -1 0 -13Z" stroke="none" />
}

function Talk({ side, time }: View) {
  if (side === 'server') {
    return voices.map(({ name, color, up }) => {
      const heard = time - getDelay(name, side)
      return speech
        .filter(({ person }) => person === name)
        .map(({ text, from, until }) => (
          <text
            key={text}
            x="180"
            y={73 + 27 * up}
            fontSize="26"
            textAnchor="middle"
            fill={color}
            opacity={glow(heard, from, until)}
          >
            {text}
          </text>
        ))
    })
  }
  const now = clamp((time - CALL.from) / (CALL.to - CALL.from)) * MOMENTS
  const opacity = glide((time - 1.2) / 0.4)
  return voices.map(({ name, color, up, sound, Icon }) => (
    <g key={name} stroke={color} strokeWidth="3.4" style={{ opacity }}>
      <g transform={`translate(28 ${64 + 26 * up})`} fill={color}>
        <Icon />
      </g>
      {sound.map((loud, i) => {
        const end = 5 + 48 * loud * spring((now - i) / 10, 9)
        return (
          <path
            key={i}
            d={`M${56 + i * 6} ${64 + 5 * up}V${(64 + end * up).toFixed(1)}`}
            opacity={clamp(now - i) * lerp(0.35, 1, Math.ceil(loud))}
          />
        )
      })}
    </g>
  ))
}

const SIZE = 12

function Upload({ side, time }: View) {
  const sent = clamp((time - upload.from) / (upload.to - upload.from))
  if (side === 'browser') {
    const saved = glide((time - upload.saved - TRAVEL) / 0.6)
    return (
      <>
        <g
          transform={`translate(${lerp(180, 84, saved)} 64) scale(1.5)`}
          style={{ opacity: glide((time - 0.3) / 0.4) }}
        >
          <FileShape />
        </g>
        <text x="152" y="72" fontSize="25" opacity={saved * saved}>
          Saved beach.jpg
        </text>
      </>
    )
  }
  const arrived = spring(time - upload.to - 0.1, 14)
  return (
    <>
      <clipPath id="tour-sent">
        <rect x="-32" y={36 - 72 * sent} width="64" height={72 * sent} />
      </clipPath>
      <g transform="translate(96 64) scale(1.5)" style={{ opacity: glide((time - 1.1) / 0.4) }}>
        <rect
          x="-28"
          y="-34"
          width="56"
          height="68"
          rx="7"
          stroke="#5d5f66"
          strokeWidth="1.5"
          strokeDasharray="3 5"
          opacity={1 - arrived}
          fill="none"
        />
        <g clipPath="url(#tour-sent)">
          <FileShape />
        </g>
        <g transform="translate(20 25)">
          <g style={pop(arrived)}>
            <Check />
          </g>
        </g>
      </g>
      <text x="166" y="79" fontSize="42" fontWeight="600" style={enter(time - upload.from)}>
        {Math.round(SIZE * sent)} MB
      </text>
    </>
  )
}

function glow(time: number, start: number, end: number) {
  return glide((time - start) / 0.18) - glide((time - end) / 0.42)
}

/** From white to the brand's yellow */
function brighten(light: number) {
  return { fill: `color-mix(in srgb, var(--brand) ${Math.round(100 * light)}%, #f5f5f3)` }
}

function enter(time: number) {
  const opacity = spring(time, 15)
  return { opacity, transform: `translateY(${8 * (1 - opacity)}px)` }
}

function pop(shown: number) {
  return { opacity: shown, transform: `scale(${0.6 + 0.4 * shown})` }
}
