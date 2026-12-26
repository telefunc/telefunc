export { BoardWindow }
export type { CursorPosition }

import React, { forwardRef, useId, useRef, useState } from 'react'
import { Cursor } from './Cursor'
import { type Board, type Move, cards, columns, find } from './board'
import { Window } from './Window'

/** In fractions of the board's size */
type CursorPosition = { x: number; y: number; isScripted: boolean }
type Drag = { id: string; startX: number; startY: number; x: number; y: number }

const DRAG_DISTANCE = 6

type Props = {
  name: string
  board: Board
  /** The card that was opened last, which its document came from */
  openedId: string
  /** Whether the teammate presses this card */
  isPressed?: boolean
  /** The card that the teammate is moving */
  carried?: string | null
  ownCursor?: CursorPosition | null
  otherCursor: CursorPosition | null
  otherPerson: string
  onMove: (move: Move) => void
  onOpen: (id: string, isKeyboard?: boolean) => void
  onCursor: (cursor: CursorPosition | null) => void
}

const BoardWindow = forwardRef<HTMLDivElement, Props>(function BoardWindow(props, ref) {
  const { name, board, openedId, isPressed, carried, ownCursor, otherCursor, otherPerson, onMove, onOpen, onCursor } =
    props
  const hintId = useId()
  const boardRef = useRef<HTMLDivElement>(null)
  const [drag, setDrag] = useState<Drag | null>(null)

  const getPosition = (event: React.PointerEvent) => {
    const { left, top, width, height } = event.currentTarget.getBoundingClientRect()
    return { x: (event.clientX - left) / width, y: (event.clientY - top) / height, isScripted: false }
  }
  const onPointerMove = (event: React.PointerEvent) => {
    if (event.pointerType === 'mouse') onCursor(getPosition(event))
    if (drag) setDrag({ ...drag, x: event.clientX, y: event.clientY })
  }
  const startDrag = (event: React.PointerEvent, id: string) => {
    if (event.button !== 0) return
    boardRef.current?.setPointerCapture(event.pointerId)
    setDrag({ id, startX: event.clientX, startY: event.clientY, x: event.clientX, y: event.clientY })
  }
  const endDrag = (event: React.PointerEvent) => {
    if (!drag) return
    setDrag(null)
    const isClick = Math.hypot(drag.x - drag.startX, drag.y - drag.startY) < DRAG_DISTANCE
    if (isClick) return onOpen(drag.id)
    const target = Math.floor(getPosition(event).x * columns.length)
    const newColumn = Math.max(0, Math.min(columns.length - 1, target))
    move(drag.id, newColumn)
  }
  const move = (id: string, column: number) => {
    if (columns[column] && column !== find(board, id).column) onMove({ id, column })
  }
  const onKeyDown = (event: React.KeyboardEvent, id: string) => {
    const { column } = find(board, id)
    if (event.key === 'ArrowLeft') move(id, column - 1)
    if (event.key === 'ArrowRight') move(id, column + 1)
  }
  const onKeyboardClick = (event: React.MouseEvent, id: string) => {
    // `endDrag()` handles the mouse and touch
    if (event.detail === 0) onOpen(id, true)
  }

  return (
    <Window ref={ref} name={name}>
      <div
        ref={boardRef}
        className="window-body board"
        onPointerMove={onPointerMove}
        onPointerLeave={() => onCursor(null)}
        onPointerUp={endDrag}
        onPointerCancel={() => setDrag(null)}
      >
        {columns.map((column, i) => (
          <div key={column} className="board-column">
            {column}
            <span>{board[i].length}</span>
          </div>
        ))}
        {cards.map(({ id, title, tag }) => {
          const { column, row } = find(board, id)
          const style = {
            '--column': column,
            '--row': row,
            '--count': board[column].length,
            '--drag-x': '0px',
            '--drag-y': '0px',
          }
          const isDragged = drag?.id === id
          if (drag && isDragged) {
            style['--drag-x'] = `${drag.x - drag.startX}px`
            style['--drag-y'] = `${drag.y - drag.startY}px`
          }
          return (
            <button
              key={id}
              type="button"
              className="card"
              style={style as React.CSSProperties}
              data-crowded={board[column].length > 3}
              data-dragged={isDragged}
              data-carried={carried === id}
              data-opened={openedId === id}
              data-pressed={isPressed && openedId === id}
              aria-describedby={hintId}
              onPointerDown={(event) => startDrag(event, id)}
              onClick={(event) => onKeyboardClick(event, id)}
              onKeyDown={(event) => onKeyDown(event, id)}
            >
              <span className="card-title">{title}</span>
              <span className="sr-only">, in {columns[column]}</span>
              <span className="card-tag" data-tag={tag}>
                {tag}
              </span>
            </button>
          )
        })}
        <span id={hintId} hidden>
          The left and right keys move the card
        </span>
        {otherCursor && <Cursor person={otherPerson} position={otherCursor} />}
        {ownCursor?.isScripted && <Cursor person="self" position={ownCursor} />}
      </div>
    </Window>
  )
})
