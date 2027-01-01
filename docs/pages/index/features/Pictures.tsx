export { LiveQueries, Rooms, SharedDocuments, Streams, Channels, Files, Bag, FileShape }

import React from 'react'
import { Arrows, Check, type SceneProps } from '../../../components/Picture/Parts'
import { answer, orders, rooms, transfer, typing } from './story'
import { bars, words } from './voice'

const pointer = 'M2 1.8 15.6 9.4 9.3 11 6.4 17.2Z'

/** A window: in every picture, 22 units from the edge */
function Pane({ x = 22, width = 108, height = 108 }: { x?: number; width?: number; height?: number }) {
  return <rect className="pane" x={x} y="22" width={width} height={height} rx="14" />
}

function Bag() {
  return (
    <>
      <path d="M-21 -15H21L25 22.5Q25 29 18 29H-18Q-25 29 -25 22.5Z" />
      <path d="M-10 -8V-17a10 10 0 0 1 20 0v9" fill="none" stroke="#f5f5f3" strokeWidth="4" />
      <path d="M-10 -6a10 10 0 0 0 20 0" fill="none" stroke="#26282c" strokeWidth="3" />
    </>
  )
}

function LiveQueries({ move }: SceneProps) {
  return (
    <>
      <Pane />
      <g transform="translate(76 76) scale(1.17)">
        <g {...move(orders.bag)}>
          <Bag />
        </g>
      </g>
      <g transform="translate(94 98)">
        <g {...move(orders.check)}>
          <Check />
        </g>
      </g>
      <g transform="translate(78 76)">
        <path d={pointer} stroke="#17181b" strokeWidth="1.5" {...move(orders.pointer)} />
      </g>
      <g transform="translate(160 76)">
        <Arrows move={move} start={1.02} end={1.4} />
      </g>
      <Pane x={190} />
      <text x="244" y="51" fill="#c9cacd" fontSize="13" textAnchor="middle">
        Orders
      </text>
      <g transform="translate(244 70)" fontSize="30" fontWeight="600" textAnchor="middle">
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
      <g transform="translate(210 110)" fill="#73757c">
        {[6, 9, 7, 13, 9, 14, 12, 16].map((height, i) => (
          <rect key={i} x={i * 7.8} y={-height} width="5.6" height={height} rx="1.6" />
        ))}
        <g {...move(orders.bar)}>
          <rect x="62.4" y="-20" width="5.6" height="20" rx="1.6" fill="#f5f5f3" />
          <rect x="62.4" y="-20" width="5.6" height="20" rx="1.6" fill="var(--brand)" {...move(orders.highlight)} />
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

function Rooms({ move }: SceneProps) {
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
      <g transform="translate(20.5 20.5)">
        <g {...move(rooms.leo)}>
          <Pointer name="Leo" />
        </g>
      </g>
      <g transform="translate(264 118)" textAnchor="middle" fontSize="12" fontWeight="600" fill="#141517">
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

function SharedDocuments({ move }: SceneProps) {
  return (
    <g transform="translate(28 83.5)" fontSize="24">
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
            <rect x="3" y="-43" width="39" height="22" rx="5" />
            <rect x="3" y="-32" width="2.5" height="38" rx="1" />
            <text x="22" y="-27">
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
              <rect x="3" y="-21" width="2.5" height="38" rx="1" />
              <rect x="3" y="6" width="39" height="22" rx="5" />
              <text x="22" y="22">
                Ben
              </text>
            </g>
          </g>
        </g>
      </g>
    </g>
  )
}

function Streams({ move }: SceneProps) {
  return (
    <>
      <Pane x={142} width={156} height={34} />
      <text x="220" y="44" fontSize="15" textAnchor="middle">
        Where’s my order?
      </text>
      <path d="M34 77Q35 89 46 90Q35 91 34 103Q33 91 22 90Q33 89 34 77Z" />
      <g transform="translate(56 98)" fontSize="23">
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

function Words({ move, spoken }: SceneProps & { spoken: typeof words.question }) {
  return spoken.map(({ word, enter }) => (
    <tspan key={word} {...move(enter)}>
      {word}{' '}
    </tspan>
  ))
}

function Channels({ move }: SceneProps) {
  return (
    <>
      <Pane width={276} />
      <g fontSize="17" textAnchor="middle">
        <text x="160" y="50.5">
          <Words move={move} spoken={words.question} />
        </text>
        <text x="160" y="114" fill="var(--brand)">
          <Words move={move} spoken={words.answer} />
        </text>
      </g>
      <g transform="translate(160 76)" strokeWidth="5">
        {bars.map(({ x, height, answers }) => (
          <g key={x} transform={`translate(${x} 0)`}>
            <g {...move(height)}>
              <path d="M0 -1V1" vectorEffect="non-scaling-stroke" stroke="#f5f5f3" />
              <path d="M0 -1V1" vectorEffect="non-scaling-stroke" stroke="var(--brand)" {...move(answers)} />
            </g>
          </g>
        ))}
      </g>
    </>
  )
}

function FileIcon() {
  return (
    <g id="feature-file">
      <FileShape />
    </g>
  )
}

function FileShape() {
  return (
    <>
      <path d="M-22 -35H9L29 -15V28Q29 35 22 35H-22Q-29 35 -29 28V-28Q-29 -35 -22 -35" />
      <path d="M9 -35V-21Q9 -15 15 -15H29Z" fill="#a2a4ac" />
      <rect x="-20" y="-6" width="40" height="30" rx="4" fill="#91c6ff" />
      <circle cx="10" cy="2" r="3.5" />
      <path d="M-20 17 -8 3 5 17 11 11 20 20Q20 24 16 24H-16Q-20 24 -20 20Z" fill="#2f6fed" />
    </>
  )
}

function Files({ move }: SceneProps) {
  return (
    <>
      <g transform="translate(76 67)">
        <FileIcon />
      </g>
      <g transform="translate(160 67)">
        <Arrows move={move} start={0.65} end={1.9} />
      </g>
      <g transform="translate(244 67)">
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
      <g transform="translate(76 67)">
        <g {...move(transfer.file)}>
          <use href="#feature-file" />
        </g>
      </g>
      <g transform="translate(262 91)">
        <g {...move(transfer.check)}>
          <Check />
        </g>
      </g>
      <g transform="translate(47 116)">
        <rect width="226" height="4" rx="2" fill="#55575e" />
        <rect width="226" height="4" rx="2" fill="var(--brand)" {...move(transfer.progress)} />
      </g>
    </>
  )
}
