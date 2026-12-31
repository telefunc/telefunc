export { LiveQueries, Rooms, SharedDocuments, Streams, Channels, Files }

import React from 'react'
import type { Picture } from './play'
import { answer, orders, rooms, signal, transfer, typing, volume } from './story'

type Props = { move: Picture['move'] }

function Arrows({ move, start, end }: Props & { start: number; end: number }) {
  return (
    <g fill="none" stroke="#edefef" strokeWidth="2.4">
      {[0, 1, 2].map((i) => (
        <g key={i} transform={`translate(${i * 13 - 13} 0)`}>
          <path d="M-3 -5.3 2.8 0 -3 5.3" opacity={0.19 + i * 0.13} />
          <path d="M-3 -5.3 2.8 0 -3 5.3" stroke="var(--brand)" {...move(signal(start, end, i))} />
        </g>
      ))}
    </g>
  )
}

function Check() {
  return (
    <>
      <circle r="13" fill="#93dfac" stroke="#202125" strokeWidth="2.5" />
      <path d="m-4.5 0 3 3 6-6.5" stroke="#17181b" strokeWidth="2.5" fill="none" />
    </>
  )
}

const pointer = 'M2 1.8 15.6 9.4 9.3 11 6.4 17.2Z'

function LiveQueries({ move }: Props) {
  return (
    <>
      <rect className="pane" x="23" y="28" width="108" height="96" rx="14" />
      <g transform="translate(77 80)">
        <g {...move(orders.bag)}>
          <path d="M-21 -20H21L25 20Q25 24 20 24H-20Q-25 24 -25 20Z" />
          <path d="M-10 -13V-22a10 10 0 0 1 20 0v9" fill="none" stroke="#f5f5f3" strokeWidth="4" />
          <path d="M-10 -11a10 10 0 0 0 20 0" fill="none" stroke="#26282c" strokeWidth="3" />
        </g>
      </g>
      <g transform="translate(97 98)">
        <g {...move(orders.check)}>
          <Check />
        </g>
      </g>
      <g transform="translate(79 75)">
        <path d={pointer} stroke="#17181b" strokeWidth="1.5" {...move(orders.pointer)} />
      </g>
      <g transform="translate(160 76)">
        <Arrows move={move} start={1.02} end={1.4} />
      </g>
      <rect className="pane" x="189" y="28" width="108" height="96" rx="14" />
      <g transform="translate(243 62)" textAnchor="middle">
        <text y="-10" fill="#c9cacd" fontSize="13">
          Orders
        </text>
        <g transform="translate(0 12)" fontSize="30" fontWeight="600">
          <g {...move(orders.count)}>
            <text y="10" {...move(orders.before)}>
              128
            </text>
            <text y="10" {...move(orders.after)}>
              129
            </text>
            <text y="10" fill="var(--brand)" {...move(orders.highlight)}>
              129
            </text>
          </g>
        </g>
      </g>
      <g transform="translate(208 112)" fill="#73757c">
        {[6, 9, 7, 13, 9, 14, 12, 16].map((height, i) => (
          <rect key={i} x={i * 8} y={-height} width="5.5" height={height} rx="1.6" />
        ))}
        <g {...move(orders.bar)}>
          <rect x="64" y="-20" width="5.5" height="20" rx="1.6" fill="#f5f5f3" />
          <rect x="64" y="-20" width="5.5" height="20" rx="1.6" fill="var(--brand)" {...move(orders.highlight)} />
        </g>
      </g>
    </>
  )
}

function Pointer({ name }: { name: string }) {
  return (
    <g data-person={name}>
      <path transform="scale(1.25)" d={pointer} stroke="white" strokeWidth="1.3" />
      <rect x="15" y="20" width="44" height="24" rx="6" />
      <text x="37" y="37">
        {name}
      </text>
    </g>
  )
}

function Rooms({ move }: Props) {
  return (
    <>
      <pattern id="room-dots" width="16" height="16" patternUnits="userSpaceOnUse">
        <circle className="room-grid" cx="8" cy="4" r="1" />
      </pattern>
      <rect width="320" height="152" fill="url(#room-dots)" />
      <g transform="translate(72 68)">
        <g {...move(rooms.ben)}>
          <Pointer name="Ben" />
        </g>
      </g>
      <g transform="translate(196 41)">
        <g {...move(rooms.mia)}>
          <Pointer name="Mia" />
        </g>
      </g>
      <g transform="translate(23 15)">
        <g {...move(rooms.leo)}>
          <Pointer name="Leo" />
        </g>
      </g>
      <g transform="translate(269 122)" textAnchor="middle" fontSize="12" fontWeight="600" fill="#141517">
        <g transform="translate(-22 0)">
          <g {...move(rooms.departure)}>
            <circle r="13" fill="#91daae" stroke="#17181b" strokeWidth="2" />
            <text y="4">L</text>
          </g>
        </g>
        <circle r="13" fill="#91c6ff" stroke="#17181b" strokeWidth="2" />
        <text y="4">B</text>
        <g transform="translate(22 0)">
          <g {...move(rooms.arrival)}>
            <circle r="13" fill="#cdaaff" stroke="#17181b" strokeWidth="2" />
            <text y="4">M</text>
          </g>
        </g>
      </g>
    </>
  )
}

const friday = typing('Friday', [14, 8.5, 5, 14, 12.5, 12], 0.92)
const noon = typing('noon', [14, 13.5, 13.5, 14], 1.29)

function SharedDocuments({ move }: Props) {
  return (
    <g transform="translate(37 85)" fontSize="24">
      <text>Meet</text>
      <g transform="translate(63 0)">
        <text>
          {friday.letters.map(({ letter, show }, i) => (
            <tspan key={i} {...move(show)}>
              {letter}
            </tspan>
          ))}
        </text>
        <g {...move(friday.caret)}>
          <g data-person="Mia">
            <rect x="2" y="-43" width="39" height="22" rx="5" />
            <rect x="2" y="-32" width="2.5" height="38" rx="1" />
            <text x="21" y="-27">
              Mia
            </text>
          </g>
          <text x="10">at</text>
          <g transform="translate(38 0)">
            <text>
              {noon.letters.map(({ letter, show }, i) => (
                <tspan key={i} {...move(show)}>
                  {letter}
                </tspan>
              ))}
            </text>
            <g data-person="Ben" {...move(noon.caret)}>
              <rect x="2" y="-21" width="2.5" height="38" rx="1" />
              <rect x="2" y="6" width="39" height="22" rx="5" />
              <text x="21" y="22">
                Ben
              </text>
            </g>
          </g>
        </g>
      </g>
    </g>
  )
}

function Streams({ move }: Props) {
  return (
    <>
      <rect className="pane" x="135" y="24" width="156" height="34" rx="16" />
      <text x="213" y="46" fontSize="15" textAnchor="middle">
        Where’s my order?
      </text>
      <path d="M42 70Q43 82 54 83Q43 84 42 96Q41 84 30 83Q41 82 42 70Z" />
      <g transform="translate(64 91)" fontSize="23">
        {answer.map(({ word, x, y, enter, light }) => (
          <g key={word} transform={`translate(${x} ${y})`}>
            <g {...move(enter)}>
              <text>{word}</text>
              <text fill="var(--brand)" {...move(light)}>
                {word}
              </text>
            </g>
          </g>
        ))}
      </g>
    </>
  )
}

function Mixer({ move, level }: Props & { level: ReturnType<typeof volume> }) {
  return (
    <>
      <rect className="pane" x="-54" y="-46" width="108" height="92" rx="14" />
      <g transform="translate(0 -11)">
        <g {...move(level.sound)}>
          {[8, 14, 23, 16, 29, 38, 21, 33, 18, 12, 6].map((h, i) => (
            <rect key={i} x={7 * i - 37} y={-h / 2} width="4" height={h} rx="2" />
          ))}
        </g>
      </g>
      <g transform="translate(-40 21)">
        <rect y="-2" width="80" height="4" rx="2" fill="#55575e" />
        <rect y="-2" width="80" height="4" rx="2" {...move(level.track)} />
        <circle r="7" {...move(level.knob)} />
      </g>
    </>
  )
}

function Channels({ move }: Props) {
  return (
    <>
      <g transform="translate(77 76)">
        <Mixer move={move} level={volume(0.1, 1.92)} />
      </g>
      <g transform="translate(160 65)">
        <Arrows move={move} start={0.2} end={0.84} />
      </g>
      <g transform="translate(160 87) scale(-1 1)">
        <Arrows move={move} start={1.72} end={2.29} />
      </g>
      <g transform="translate(243 76)">
        <Mixer move={move} level={volume(0.42, 1.6)} />
      </g>
    </>
  )
}

function FileIcon() {
  return (
    <g id="feature-file">
      <path d="M-22 -35H9L29 -15V28Q29 35 22 35H-22Q-29 35 -29 28V-28Q-29 -35 -22 -35" />
      <path d="M9 -35V-21Q9 -15 15 -15H29Z" fill="#a2a4ac" />
      <rect x="-20" y="-6" width="40" height="30" rx="4" fill="#91c6ff" />
      <circle cx="10" cy="2" r="3.5" />
      <path d="M-20 17 -8 3 5 17 11 11 20 20Q20 24 16 24H-16Q-20 24 -20 20Z" fill="#2f6fed" />
    </g>
  )
}

function Files({ move }: Props) {
  return (
    <>
      <g transform="translate(77 76)">
        <FileIcon />
      </g>
      <g transform="translate(160 76)">
        <Arrows move={move} start={0.65} end={1.9} />
      </g>
      <g transform="translate(243 76)">
        <rect
          x="-29"
          y="-35"
          width="58"
          height="70"
          rx="7"
          stroke="#777981"
          strokeDasharray="4 5"
          fill="none"
          {...move(transfer.target)}
        />
        <g {...move(transfer.copy)}>
          <use href="#feature-file" />
        </g>
      </g>
      <g transform="translate(77 76)">
        <g {...move(transfer.file)}>
          <use href="#feature-file" />
        </g>
      </g>
      <g transform="translate(267 105)">
        <g {...move(transfer.check)}>
          <Check />
        </g>
      </g>
      <g transform="translate(77 126)">
        <g {...move(transfer.track)}>
          <rect width="166" height="4" rx="2" fill="#55575e" />
          <rect width="166" height="4" rx="2" fill="var(--brand)" {...move(transfer.progress)} />
        </g>
      </g>
    </>
  )
}
