export { BoardDemo }

import React, { useRef, useState } from 'react'
import { type Move, columns, find, getBoard } from './board'
import { BoardWindow, type CursorPosition } from './BoardWindow'
import { TEAMMATE, YOU, useSync } from './useSync'
import { type DemoProps, usePress, useTeammate, wait } from './useTeammate'

const script: Move[] = [
  { id: 'search', column: 2 },
  { id: 'login', column: 1 },
  { id: 'notes', column: 0 },
  { id: 'search', column: 1 },
  { id: 'login', column: 0 },
  { id: 'notes', column: 1 },
]
/** Then the teammate opens a card, during the tour */
const TOUR_MOVES = 2

function BoardDemo({ cardId, isTour, onOpenCard }: DemoProps) {
  const ref = useRef<HTMLDivElement>(null)
  const { windows, send, getVisible } = useSync<Move>()
  const [yourCursor, setYourCursor] = useState<CursorPosition | null>(null)
  const [teammateCursor, setTeammateCursor] = useState<CursorPosition | null>(null)
  const [carried, setCarried] = useState<string | null>(null)
  const board = getBoard(getVisible(YOU))
  const teammateBoard = getBoard(getVisible(TEAMMATE))

  const { isPressed, press } = usePress()
  const step = useRef(0)
  const act = async () => {
    if (isTour && step.current === TOUR_MOVES) {
      const { column, row } = find(teammateBoard, cardId)
      setTeammateCursor(getCursorOnCard(column, row))
      await wait(1000)
      await press()
      return 'end'
    }
    const move = script[step.current % script.length]
    step.current++
    const start = find(teammateBoard, move.id)
    if (start.column === move.column) return
    setTeammateCursor(getCursorOnCard(start.column, start.row))
    await wait(900)
    setCarried(move.id)
    setTeammateCursor(getCursorOnCard(move.column, 0))
    send(TEAMMATE, move)
    await wait(900)
    setCarried(null)
    await wait(1200)
  }
  const onEnd = () => {
    if (isTour) onOpenCard(cardId)
  }
  useTeammate(ref, act, onEnd)

  return (
    <div ref={ref} className="windows">
      <BoardWindow
        ref={windows[YOU]}
        name="You"
        openedId={cardId}
        board={board}
        otherPerson="teammate"
        otherCursor={teammateCursor}
        onMove={(move) => send(YOU, move)}
        onOpen={onOpenCard}
        onCursor={setYourCursor}
      />
      <BoardWindow
        ref={windows[TEAMMATE]}
        name="Your teammate"
        openedId={cardId}
        isPressed={isPressed}
        board={teammateBoard}
        carried={carried}
        ownCursor={teammateCursor}
        otherPerson="you"
        otherCursor={yourCursor}
        onMove={(move) => send(TEAMMATE, move)}
        onOpen={onOpenCard}
        onCursor={setTeammateCursor}
      />
    </div>
  )
}

function getCursorOnCard(column: number, row: number): CursorPosition {
  return { x: (column + 0.62) / columns.length, y: 0.2 + row * 0.2875, isScripted: true }
}
