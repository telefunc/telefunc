export { Results }

import React, { type ReactNode } from 'react'
import { Check } from '../../../components/Picture/Parts'
import { FileShape } from '../../index/features/Pictures'
import { clamp, glide, spring } from '../../index/film/time'
import { Call } from './Call'
import { day, members, messages, orders, question, records, time as hour, TRAVEL, upload, words } from './examples'
import { Lines } from './Lines'
import { brighten, enter, glow } from './motion'

type View = { time: number }

const pictures: Record<string, (view: View) => ReactNode> = {
  'Live queries': Orders,
  Rooms: Chat,
  Documents: Invitation,
  Streams: Answer,
  Channels: Call,
  Files: Upload,
}

/** What comes out of an example: what the user sees in the browser, and what your server has. Both fill their side. */
function Results({ name, side, time }: View & { name: string; side: 'browser' | 'server' }) {
  if (side === 'server') return <Lines lines={records[name]} time={time} />
  const Picture = pictures[name]
  return (
    <svg className="tour-result" viewBox="0 0 360 126" aria-hidden="true">
      <Picture time={time} />
    </svg>
  )
}

const bars = [6, 9, 7, 13, 9, 14, 12, 16]

function Orders({ time }: View) {
  const seen = orders.filter(({ at }) => time >= at + TRAVEL)
  const shown = spring(time - orders[0].at - TRAVEL, 12)
  const light = Math.max(...orders.slice(1).map(({ at }) => glow(time, at + TRAVEL, at + TRAVEL + 0.5)))
  const today = seen.length * 8
  return (
    <g style={{ opacity: shown }}>
      <text y="24" fontSize="15" fill="#a4a6ab">
        Orders today
      </text>
      <text x="-2" y="104" fontSize="66" fontWeight="600" style={brighten(light)}>
        {seen.at(-1)?.count}
      </text>
      <g transform="translate(168 103)" fill="#4b4d54">
        {bars.map((height, i) => (
          <rect key={i} x={i * 22} y={-4.4 * height * shown} width="15" height={4.4 * height * shown} rx="3" />
        ))}
        <rect x="177" y={-58 - today} width="15" height={58 + today} rx="3" style={brighten(light)} />
      </g>
    </g>
  )
}

const colors: Record<string, string> = { Leo: '#91daae', Ben: '#91c6ff', Mia: '#cdaaff' }

function Chat({ time }: View) {
  const [first, second] = messages
  return (
    <>
      <g style={enter(time - first.at - TRAVEL)}>
        <rect y="14" width="156" height="42" rx="21" fill="#2d2f34" />
        <text x="78" y="41" fontSize="18" textAnchor="middle">
          {first.text}
        </text>
      </g>
      <g style={enter(time - second.at)}>
        <rect x="256" y="70" width="104" height="42" rx="21" fill="#2f6fed" />
        <text x="308" y="97" fontSize="18" textAnchor="middle">
          {second.text}
        </text>
      </g>
      {members.names.map((name, i) => (
        <g key={name} style={enter(time - members.at - TRAVEL - i * 0.07)}>
          <g transform={`translate(${307 + i * 20} 35)`} textAnchor="middle">
            <circle r="13" fill={colors[name]} stroke="#17181b" strokeWidth="2" />
            <text y="4" fontSize="12" fontWeight="600" fill="#141517">
              {name[0]}
            </text>
          </g>
        </g>
      ))}
    </>
  )
}

/** The part of `text` that is there, and how wide it is */
function write(text: string, widths: number[], written: number) {
  const letters = text.slice(0, Math.floor(text.length * clamp(written)))
  return { letters, width: widths.slice(0, letters.length).reduce((sum, width) => sum + width, 0) }
}

function Invitation({ time }: View) {
  const friday = write(day.text, [14, 8.5, 5, 14, 12.5, 12], (time - TRAVEL - day.from) / (day.to - day.from))
  const noon = write(hour.text, [14, 13.5, 13.5, 14], (time - hour.from) / (hour.to - hour.from))
  return (
    <g transform="translate(-1 72) scale(1.34)" fontSize="24" style={{ opacity: glide((time - 1.2) / 0.4) }}>
      <text>Meet</text>
      <g transform="translate(62 0)">
        <text>{friday.letters}</text>
        <g transform={`translate(${friday.width} 0)`}>
          <Caret name="Mia" color="#7a4ff0" y={-43} />
          <text x="11">at</text>
          <text x="39">{noon.letters}</text>
          <g transform={`translate(${39 + noon.width} 0)`}>
            <Caret name="You" color="#2f6fed" y={8} />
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

function Answer({ time }: View) {
  return (
    <>
      <rect x="240" y="2" width="120" height="42" rx="21" fill="#2d2f34" />
      <text x="300" y="29" fontSize="18" textAnchor="middle">
        {question}
      </text>
      {[words.slice(0, 3), words.slice(3)].map((line, i) => (
        <text key={i} y={76 + 34 * i} fontSize="29">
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

function Upload({ time }: View) {
  const sent = clamp((time - upload.from - TRAVEL) / (upload.to - upload.from))
  const saved = glide((time - upload.saved - TRAVEL) / 0.4)
  return (
    <g style={{ opacity: glide((time - 0.3) / 0.4) }}>
      <g transform="translate(40 63) scale(1.38)">
        <FileShape />
        <g transform="translate(20 25)">
          <g style={{ opacity: saved, transform: `scale(${0.6 + 0.4 * saved})` }}>
            <Check />
          </g>
        </g>
      </g>
      <g fontSize="20">
        <text x="106" y="57" opacity={clamp(1 - 2 * saved)}>
          beach.jpg
        </text>
        <text x="106" y="57" opacity={clamp(2 * saved - 1)}>
          Saved beach.jpg
        </text>
        <text x="360" y="57" textAnchor="end" fill="#a4a6ab">
          {Math.round(100 * sent)}%
        </text>
      </g>
      <rect x="106" y="76" width="254" height="8" rx="4" fill="#383a40" />
      <rect
        x="106"
        y="76"
        width={Math.max(8, 254 * sent)}
        height="8"
        rx="4"
        fill="var(--brand)"
        opacity={clamp(50 * sent)}
      />
    </g>
  )
}
