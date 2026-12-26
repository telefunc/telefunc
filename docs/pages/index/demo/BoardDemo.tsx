export { BoardDemo }

import React, { useEffect, useRef, useState } from 'react'
import { sendSignal } from '../signal/signal'
import { useActive } from '../useActive'
import { type Board, columns, find, move, startBoard } from './board'
import { BoardWindow, type CursorPosition } from './BoardWindow'
import './demo.css'

const YOU = 0
const TEAMMATE = 1
const IDLE_TIME = 6000

/** What the teammate does while you only watch */
const script = [
  { id: 'search', column: 2 },
  { id: 'login', column: 1 },
  { id: 'notes', column: 0 },
  { id: 'search', column: 1 },
  { id: 'login', column: 0 },
  { id: 'notes', column: 1 },
]

/** Two windows of one app: a change in one reaches the other through the page's background */
function BoardDemo() {
  const ref = useRef<HTMLDivElement>(null)
  const windows = [useRef<HTMLDivElement>(null), useRef<HTMLDivElement>(null)]
  const [boards, setBoards] = useState<Board[]>([startBoard, startBoard])
  const [cursors, setCursors] = useState<(CursorPosition | null)[]>([null, null])
  const [carried, setCarried] = useState<string | null>(null)
  const lastTouched = useRef(0)
  const isActive = useActive(ref)

  const setCursor = (person: number, cursor: CursorPosition | null) => {
    setCursors((before) => {
      const next = [...before]
      next[person] = cursor
      return next
    })
  }
  const change = async (person: number, id: string, column: number) => {
    const update = (window: number) => {
      setBoards((before) =>
        before.map((board, i) => {
          if (i !== window) return board
          return move(board, id, column)
        }),
      )
    }
    update(person)
    const [from, to] = [windows[person].current, windows[1 - person].current]
    if (!from || !to) return
    await sendSignal(from, to)
    update(1 - person)
  }

  const latest = useRef({ boards, change })
  latest.current = { boards, change }
  useEffect(() => {
    if (!isActive) return
    let isStopped = false
    const wait = (ms: number) => new Promise((resolve) => setTimeout(resolve, ms))
    const play = async () => {
      await wait(1200)
      for (let step = 0; !isStopped; step++) {
        if (Date.now() - lastTouched.current < IDLE_TIME) {
          await wait(500)
          continue
        }
        const { id, column } = script[step % script.length]
        const start = find(latest.current.boards[TEAMMATE], id)
        if (start.column === column) continue
        setCursor(TEAMMATE, getCursorOnCard(start.column, start.row))
        await wait(900)
        if (isStopped) return
        setCarried(id)
        setCursor(TEAMMATE, getCursorOnCard(column, 0))
        latest.current.change(TEAMMATE, id, column)
        await wait(900)
        setCarried(null)
        await wait(1700)
      }
    }
    play()
    return () => {
      isStopped = true
      setCarried(null)
    }
  }, [isActive])

  const touch = () => {
    lastTouched.current = Date.now()
  }
  return (
    <div ref={ref} className="board-demo" onPointerMove={touch} onPointerDown={touch} onKeyDown={touch}>
      {['You', 'Your teammate'].map((name, person) => (
        <BoardWindow
          key={name}
          ref={windows[person]}
          name={name}
          board={boards[person]}
          carried={(person === TEAMMATE && carried) || null}
          ownCursor={(person === TEAMMATE && cursors[TEAMMATE]) || null}
          otherCursor={cursors[1 - person]}
          otherPerson={['teammate', 'you'][person]}
          onMove={(id, column) => change(person, id, column)}
          onCursor={(cursor) => setCursor(person, cursor)}
        />
      ))}
    </div>
  )
}

function getCursorOnCard(column: number, row: number): CursorPosition {
  return { x: (column + 0.62) / columns.length, y: 0.2 + row * 0.235, isScripted: true }
}
