export { fiveParts }

import React from 'react'
import { Chevrons, type SceneProps } from '../../../components/Picture/Parts'
import { returns } from '../../../components/Picture/motion'
import { Board } from './whiteboard/Board'
import { FiveParts, type Layout } from './whiteboard/FiveParts'
import { duration, MERGED, running } from './whiteboard/story'

const label =
  'A whiteboard where Mia and Ben draw and talk. Five parts run it: an API, pointers, sync, voice, and a check of who has access, which each of the other four needs. Then one function takes the place of all five, and everything on the board goes on.'

const beside: Layout = {
  middle: { x: 560, y: 170 },
  places: {
    API: { x: 470, y: 56 },
    Pointers: { x: 630, y: 92 },
    Sync: { x: 486, y: 168 },
    Access: { x: 634, y: 218 },
    Voice: { x: 496, y: 284 },
  },
  wires: [
    { part: 'API', d: 'M360 82C386 82 392 56 414 56' },
    { part: 'Pointers', d: 'M360 128C440 128 500 104 574 92' },
    { part: 'Voice', d: 'M360 246C394 246 404 284 440 284' },
    { part: 'API', d: 'M500 78C540 120 560 180 600 196' },
    { part: 'Pointers', d: 'M640 114C664 144 660 170 646 196' },
    { part: 'Sync', d: 'M614 114C590 150 560 156 542 162' },
    { part: 'Sync', d: 'M542 180C566 190 560 214 578 218' },
    { part: 'Voice', d: 'M446 78C400 130 406 220 462 262' },
    { part: 'Voice', d: 'M552 284C590 284 612 268 626 240' },
  ],
}
const below: Layout = {
  middle: { x: 160, y: 418 },
  places: {
    API: { x: 72, y: 334 },
    Pointers: { x: 246, y: 346 },
    Sync: { x: 82, y: 414 },
    Access: { x: 244, y: 440 },
    Voice: { x: 104, y: 492 },
  },
  wires: [
    { part: 'API', d: 'M58 270V312' },
    { part: 'Pointers', d: 'M236 270C236 296 250 300 250 324' },
    { part: 'Voice', d: 'M150 270C150 340 176 420 140 470' },
    { part: 'API', d: 'M110 356C150 380 170 430 188 436' },
    { part: 'Pointers', d: 'M262 368C276 388 272 404 262 418' },
    { part: 'Sync', d: 'M190 352C168 372 168 404 138 410' },
    { part: 'Sync', d: 'M138 424C160 430 160 448 188 448' },
    { part: 'Voice', d: 'M160 496C200 496 226 488 236 462' },
  ],
}

function Beside({ move }: SceneProps) {
  return (
    <>
      <g transform="translate(24 24) scale(1.12)">
        <Board move={move} />
      </g>
      <FiveParts move={move} layout={beside} />
      <g {...move(working)}>
        <g transform="translate(420 152) scale(1.4)">
          <Chevrons move={move} light={running} />
        </g>
        <g transform="translate(420 188) scale(-1.4 1.4)">
          <Chevrons move={move} light={running} />
        </g>
      </g>
    </>
  )
}

function Below({ move }: SceneProps) {
  return (
    <>
      <g transform="translate(10 10)">
        <Board move={move} />
      </g>
      <FiveParts move={move} layout={below} />
      <g {...move(working)}>
        <g transform="translate(144 314) rotate(90) scale(1.2)">
          <Chevrons move={move} light={running} />
        </g>
        <g transform="translate(176 314) rotate(-90) scale(1.2)">
          <Chevrons move={move} light={running} />
        </g>
      </g>
    </>
  )
}

function working(time: number) {
  return { opacity: returns(time, MERGED + 0.25) }
}

const fiveParts = {
  beside: { Scene: Beside, viewBox: '0 0 720 339', duration, label },
  below: { Scene: Below, viewBox: '0 0 320 524', duration, label },
}
