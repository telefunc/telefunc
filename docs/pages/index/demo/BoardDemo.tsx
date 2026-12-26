export { BoardDemo }

import React, { useRef, useState } from 'react'
import { type Board, type Move, columns, find, getBoard } from './board'
import { BoardWindow, type CardDrag, type CursorPosition } from './BoardWindow'
import { LATENCY, TEAMMATE, YOU, useSync } from './useSync'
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
  const [yourDrag, setYourDrag] = useState<CardDrag | null>(null)
  const [teammateDrag, setTeammateDrag] = useState<CardDrag | null>(null)
  const [carried, setCarried] = useState<string | null>(null)
  const board = getBoard(getVisible(YOU))
  const teammateBoard = getBoard(getVisible(TEAMMATE))

  const { isPressed, press } = usePress()
  const step = useRef(0)
  const act = async () => {
    if (isTour && step.current === TOUR_MOVES) {
      setTeammateCursor(getCursorOnCard(teammateBoard, cardId))
      await wait(1000)
      await press()
      return 'end'
    }
    const move = script[step.current % script.length]
    step.current++
    if (find(teammateBoard, move.id).column === move.column) return
    setTeammateCursor(getCursorOnCard(teammateBoard, move.id))
    await wait(900)
    setCarried(move.id)
    setTeammateCursor(getCursorPosition(move.column, 0))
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
        otherDrag={teammateDrag}
        onMove={(move) => send(YOU, move)}
        onOpen={onOpenCard}
        onCursor={(cursor) => setTimeout(setYourCursor, LATENCY, cursor)}
        onDrag={(drag) => setTimeout(setYourDrag, LATENCY, drag)}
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
        otherDrag={yourDrag}
        onMove={(move) => send(TEAMMATE, move)}
        onOpen={onOpenCard}
        onCursor={(cursor) => setTimeout(setTeammateCursor, LATENCY, cursor)}
        onDrag={(drag) => setTimeout(setTeammateDrag, LATENCY, drag)}
      />
    </div>
  )
}

function getCursorOnCard(board: Board, id: string) {
  const { column, row } = find(board, id)
  // A column's cards overlap when they don't fit
  const step = Math.min(1, 2 / Math.max(board[column].length - 1, 1))
  return getCursorPosition(column, row * step)
}

function getCursorPosition(column: number, row: number): CursorPosition {
  return { x: (column + 0.62) / columns.length, y: 0.2 + row * 0.2875, isScripted: true }
}
