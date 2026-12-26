export { BoardDemo }

import React, { useRef, useState } from 'react'
import { type Board, type Move, columns, find, getBoard } from './board'
import { BoardWindow, type CardDrag, type CursorPosition } from './BoardWindow'
import { LATENCY, TEAMMATE, YOU, useSync } from './useSync'
import { type DemoProps, usePress, useTeammate, wait } from './useTeammate'

/** What the two people move at the same time */
const script: [yours: Move, teammates: Move][] = [
  [
    { id: 'export', column: 1 },
    { id: 'search', column: 2 },
  ],
  [
    { id: 'invite', column: 0 },
    { id: 'login', column: 1 },
  ],
  [
    { id: 'export', column: 2 },
    { id: 'search', column: 1 },
  ],
  [
    { id: 'invite', column: 2 },
    { id: 'login', column: 0 },
  ],
  [
    { id: 'export', column: 0 },
    { id: 'pricing', column: 1 },
  ],
  [
    { id: 'pricing', column: 0 },
    { id: 'notes', column: 2 },
  ],
]
/** Then the teammate opens a card, during the tour */
const TOUR_STEPS = 3

function BoardDemo({ cardId, isTour, onOpenCard }: DemoProps) {
  const ref = useRef<HTMLDivElement>(null)
  const { windows, send, getVisible } = useSync<Move>()
  const [yourCursor, setYourCursor] = useState<CursorPosition | null>(null)
  const [teammateCursor, setTeammateCursor] = useState<CursorPosition | null>(null)
  const [yourDrag, setYourDrag] = useState<CardDrag | null>(null)
  const [teammateDrag, setTeammateDrag] = useState<CardDrag | null>(null)
  const [carried, setCarried] = useState<(string | null)[]>([null, null])
  const board = getBoard(getVisible(YOU))
  const teammateBoard = getBoard(getVisible(TEAMMATE))

  const { isPressed, press } = usePress()
  const step = useRef(0)
  const setCursor = [setYourCursor, setTeammateCursor]
  const carry = async (person: number, move: Move) => {
    const board = getBoard(getVisible(person))
    if (find(board, move.id).column === move.column) return
    setCursor[person](getCursorOnCard(board, move.id))
    await wait(460)
    setCarried((before) => before.with(person, move.id))
    setCursor[person](getCursorPosition(move.column, 0))
    send(person, move)
    await wait(480)
    setCarried((before) => before.with(person, null))
  }
  const act = async () => {
    if (isTour && step.current === TOUR_STEPS) {
      setYourCursor(null)
      setTeammateCursor(getCursorOnCard(teammateBoard, cardId))
      await wait(560)
      await press()
      return 'end'
    }
    const [yours, teammates] = script[step.current % script.length]
    step.current++
    const moves = [carry(TEAMMATE, teammates)]
    // Once the visitor uses the demo, they are the ones who move your cards
    if (isTour) moves.push(wait(240).then(() => carry(YOU, yours)))
    await Promise.all(moves)
    await wait(180)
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
        carried={carried}
        ownCursor={yourCursor}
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
