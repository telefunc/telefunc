export { BoardDemo }

import React, { useRef, useState } from 'react'
import { type Board, type Move, columns, find, getBoard } from './board'
import { BoardWindow, type CardDrag, type CursorPosition } from './BoardWindow'
import { LATENCY, TEAMMATE, YOU, useSync } from './useSync'
import { type DemoProps, usePress, useTeammate, wait } from './useTeammate'

/** One move after the other, so that it's easy to follow */
const script: (Move & { person: number })[] = [
  { person: TEAMMATE, id: 'search', column: 2 },
  { person: YOU, id: 'export', column: 1 },
  { person: TEAMMATE, id: 'login', column: 1 },
  { person: YOU, id: 'invite', column: 0 },
  { person: TEAMMATE, id: 'search', column: 1 },
  { person: YOU, id: 'export', column: 0 },
  { person: TEAMMATE, id: 'login', column: 0 },
  { person: YOU, id: 'invite', column: 1 },
]
/** Then the teammate opens a card, during the tour */
const TOUR_STEPS = 2
/** Which card each person carries */
const NOTHING_CARRIED: (string | null)[] = [null, null]

function BoardDemo({ cardId, isTour, onOpenCard }: DemoProps) {
  const ref = useRef<HTMLDivElement>(null)
  const { windows, send, getVisible } = useSync<Move>()
  const [yourCursor, setYourCursor] = useState<CursorPosition | null>(null)
  const [teammateCursor, setTeammateCursor] = useState<CursorPosition | null>(null)
  const [yourDrag, setYourDrag] = useState<CardDrag | null>(null)
  const [teammateDrag, setTeammateDrag] = useState<CardDrag | null>(null)
  const [carried, setCarried] = useState(NOTHING_CARRIED)
  const board = getBoard(getVisible(YOU))
  const teammateBoard = getBoard(getVisible(TEAMMATE))

  const { isPressed, press } = usePress()
  const step = useRef(0)
  const isTakenOver = useRef(false)
  const isYourMouseHere = useRef(false)
  const setCursor = [setYourCursor, setTeammateCursor]
  const act = async () => {
    if (isTour && step.current === TOUR_STEPS) {
      setTeammateCursor(getCursorOnCard(teammateBoard, cardId))
      await wait(800)
      await press()
      return 'end'
    }
    const { person, id, column } = script[step.current % script.length]
    step.current++
    // Nobody else moves for the visitor while their mouse is here, or once they moved a card
    if (person === YOU && (isYourMouseHere.current || isTakenOver.current)) return
    const board = getBoard(getVisible(person))
    if (find(board, id).column === column) return
    setCursor[person](getCursorOnCard(board, id))
    await wait(700)
    setCarried(NOTHING_CARRIED.with(person, id))
    setCursor[person](getCursorPosition(column, 0))
    void send(person, { id, column })
    await wait(900)
    setCarried(NOTHING_CARRIED)
    await wait(800)
  }
  const onEnd = () => {
    if (isTour) onOpenCard(cardId)
  }
  useTeammate(ref, act, onEnd, { isPolite: true })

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
        onMove={(move) => {
          isTakenOver.current = true
          void send(YOU, move)
        }}
        onOpen={onOpenCard}
        onCursor={(cursor) => {
          isYourMouseHere.current = cursor !== null
          setTimeout(setYourCursor, LATENCY, cursor)
        }}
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
