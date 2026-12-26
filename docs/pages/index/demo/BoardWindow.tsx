export { BoardWindow }
export type { CursorPosition }

import React, { forwardRef, useRef, useState } from 'react'
import { Cursor } from './Cursor'
import { type Board, cards, columns, find } from './board'

/** In fractions of the board's size */
type CursorPosition = { x: number; y: number; isScripted: boolean }
type Drag = { id: string; startX: number; startY: number; x: number; y: number }

const DRAG_DISTANCE = 6

type Props = {
  name: string
  board: Board
  /** The card that the teammate is moving */
  carried: string | null
  ownCursor: CursorPosition | null
  otherCursor: CursorPosition | null
  otherPerson: string
  onMove: (id: string, column: number) => void
  onCursor: (cursor: CursorPosition | null) => void
}

const BoardWindow = forwardRef<HTMLDivElement, Props>(function BoardWindow(props, ref) {
  const { name, board, carried, ownCursor, otherCursor, otherPerson, onMove, onCursor } = props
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
    const { column } = find(board, drag.id)
    const isClick = Math.hypot(drag.x - drag.startX, drag.y - drag.startY) < DRAG_DISTANCE
    if (isClick) return onMove(drag.id, (column + 1) % columns.length)
    const target = Math.floor(getPosition(event).x * columns.length)
    const newColumn = Math.max(0, Math.min(columns.length - 1, target))
    if (newColumn !== column) onMove(drag.id, newColumn)
  }
  const onKeyboardClick = (event: React.MouseEvent, id: string) => {
    // `endDrag()` handles the mouse and touch
    if (event.detail > 0) return
    onMove(id, (find(board, id).column + 1) % columns.length)
  }

  return (
    <div ref={ref} className="window">
      <div className="window-bar">
        <span className="window-dots" aria-hidden="true" />
        <span className="window-title">{name}</span>
        <span className="window-live">Live</span>
      </div>
      <div
        ref={boardRef}
        className="board"
        data-dragging={drag !== null}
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
              data-dragged={isDragged}
              data-carried={carried === id}
              onPointerDown={(event) => startDrag(event, id)}
              onClick={(event) => onKeyboardClick(event, id)}
            >
              <span className="card-title">{title}</span>
              <span className="sr-only">, in {columns[column]}, move to the next column</span>
              <span className="card-tag" data-tag={tag}>
                {tag}
              </span>
            </button>
          )
        })}
        {otherCursor && <Cursor person={otherPerson} position={otherCursor} />}
        {ownCursor?.isScripted && <Cursor person="self" position={ownCursor} />}
      </div>
    </div>
  )
})
