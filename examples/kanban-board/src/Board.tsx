export { Board }

import { useEffect, useMemo, useRef, useState, useSyncExternalStore, type PointerEvent } from 'react'
import { STATUSES, STATUS_LABELS, type Cursor, type Status, type Task } from './board'
import { useBoard } from './useBoard'
import { Avatars, RemoteCursors, cursorPublisher, useRoom, type Joined } from './Presence'
import { TaskCard } from './TaskCard'
import { TaskModal, errorMessage } from './TaskModal'
import { CodeDrawer } from './CodeDrawer'

type Filter = 'board' | Status
type Editing = { task: Task | undefined; status: Status }
/** A card held by the pointer: a drag once it moves 4px. */
type Held = {
  task: Task
  startX: number
  startY: number
  x: number
  y: number
  offsetX: number
  offsetY: number
  width: number
  isDragging: boolean
}

const DRAG_THRESHOLD_PX = 4

function Board({
  boardId,
  theme,
  onToggleTheme,
  onOpenBoard,
}: {
  boardId: string
  theme: 'light' | 'dark'
  onToggleTheme: () => void
  onOpenBoard: (boardId: string) => void
}) {
  const board = useBoard(boardId)
  const joined = useRoom(boardId)
  const [filter, setFilter] = useState<Filter>('board')
  const [editing, setEditing] = useState<Editing>()
  const [isCodeOpen, setIsCodeOpen] = useState(false)
  const [notice, setNotice] = useState<string>()
  const [drag, setDrag] = useState<{ task: Task; over: Status | null }>()
  const held = useRef<Held>(undefined)
  const ghost = useRef<HTMLDivElement>(null)
  const area = useRef<HTMLDivElement>(null)
  const justDragged = useRef(false)
  const publisher = useMemo(() => joined && cursorPublisher(joined), [joined])
  useEffect(() => () => publisher?.stop(), [publisher])

  useEffect(() => {
    if (!notice) return
    const timer = setTimeout(() => setNotice(undefined), 4000)
    return () => clearTimeout(timer)
  }, [notice])

  const columns = filter === 'board' ? STATUSES : [filter]
  const shownCount = board.tasks.filter((task) => columns.includes(task.status)).length

  /** Where the pointer is, in the column under it or the nearest one: a peer may show other columns, or none. */
  function cursorAt(event: { clientX: number; clientY: number }, draggingId: string | null): Cursor {
    const shown = [...area.current!.querySelectorAll<HTMLElement>(':scope > [data-status]')]
    const distance = (element: HTMLElement) => {
      const { left, right } = element.getBoundingClientRect()
      return Math.max(0, left - event.clientX, event.clientX - right)
    }
    const column = shown.reduce((best, next) => (distance(next) < distance(best) ? next : best))
    const rect = column.getBoundingClientRect()
    const index = STATUSES.indexOf(column.dataset.status as Status)
    const clamp = (value: number, max: number) => Math.min(max, Math.max(0, value))
    return {
      // Below 1, so that the right edge stays in this column's quarter.
      x: (index + clamp((event.clientX - rect.left) / rect.width, 0.9999)) / STATUSES.length,
      y: clamp((event.clientY - rect.top) / rect.height, 1),
      draggingId,
    }
  }

  function report(err: unknown) {
    setNotice(errorMessage(err))
  }

  function onCardPointerDown(event: PointerEvent<HTMLElement>, task: Task) {
    // On a touch screen a finger scrolls the board: tap a card to edit it, and change its status there.
    justDragged.current = false
    if (event.button !== 0 || event.pointerType === 'touch') return
    const rect = event.currentTarget.getBoundingClientRect()
    held.current = {
      task,
      startX: event.clientX,
      startY: event.clientY,
      x: event.clientX,
      y: event.clientY,
      offsetX: event.clientX - rect.left,
      offsetY: event.clientY - rect.top,
      width: rect.width,
      isDragging: false,
    }
    event.currentTarget.setPointerCapture(event.pointerId)
  }

  function onCardPointerMove(event: PointerEvent<HTMLElement>) {
    const current = held.current
    if (!current) return
    if (!current.isDragging) {
      if (Math.hypot(event.clientX - current.startX, event.clientY - current.startY) < DRAG_THRESHOLD_PX) return
      current.isDragging = true
      publisher?.flush(cursorAt(event, current.task.id))
    }
    current.x = event.clientX
    current.y = event.clientY
    placeGhost(ghost.current)
    const over = statusAt(event.clientX, event.clientY)
    if (drag?.task.id !== current.task.id || drag.over !== over) setDrag({ task: current.task, over })
  }

  /** Puts the dragged card under the pointer, without a render. */
  function placeGhost(element: HTMLDivElement | null) {
    ghost.current = element
    const current = held.current
    if (!element || !current) return
    element.style.width = `${current.width}px`
    element.style.transform = `translate3d(${current.x - current.offsetX}px, ${current.y - current.offsetY}px, 0) rotate(2deg)`
  }

  function endDrag(event: PointerEvent<HTMLElement>, isDrop: boolean) {
    const current = held.current
    held.current = undefined
    if (!current?.isDragging) return
    justDragged.current = true
    setDrag(undefined)
    publisher?.flush(cursorAt(event, null))
    const status = isDrop ? statusAt(event.clientX, event.clientY) : null
    if (status && status !== current.task.status) board.moveTask(current.task, status).catch(report)
  }

  return (
    <div className="app">
      <Header
        boardId={boardId}
        joined={joined}
        isLive={board.isLoaded && !!joined}
        theme={theme}
        onToggleTheme={onToggleTheme}
        onOpenBoard={onOpenBoard}
        onOpenCode={() => setIsCodeOpen(true)}
        onReset={() => board.resetBoard().then(() => setNotice('Demo tasks restored.'), report)}
      />
      <nav className="view-bar" aria-label="Columns">
        <div className="tabs" role="tablist">
          {(['board', ...STATUSES] as const).map((value) => (
            <button
              key={value}
              type="button"
              role="tab"
              aria-selected={filter === value}
              className="tab"
              onClick={() => setFilter(value)}
            >
              {value === 'board' ? 'Board' : STATUS_LABELS[value]}
            </button>
          ))}
        </div>
        <span className="issue-count">{shownCount} issues</span>
        <button
          type="button"
          className="button button--primary"
          onClick={() => setEditing({ task: undefined, status: filter === 'board' ? 'backlog' : filter })}
        >
          + New task
        </button>
      </nav>
      <main className="main">
        <div
          className="board-scroll"
          onPointerMove={(event) =>
            publisher?.move(cursorAt(event, held.current?.isDragging ? held.current.task.id : null))
          }
        >
          <div ref={area} className={`board board--${columns.length === 1 ? 'single' : 'all'}`}>
            {columns.map((status) => {
              const tasks = board.tasks.filter((task) => task.status === status)
              return (
                <section
                  key={status}
                  className={`column${drag?.over === status ? ' column--over' : ''}`}
                  data-status={status}
                  aria-label={STATUS_LABELS[status]}
                >
                  <header className="column__header">
                    <span className={`status-dot status-dot--${status}`} />
                    {STATUS_LABELS[status]}
                    <span className="column__count">{tasks.length}</span>
                    <button
                      type="button"
                      className="icon-button column__add"
                      aria-label={`New task in ${STATUS_LABELS[status]}`}
                      onClick={() => setEditing({ task: undefined, status })}
                    >
                      <svg width="14" height="14" viewBox="0 0 16 16" aria-hidden>
                        <path d="M8 3v10M3 8h10" stroke="currentColor" strokeWidth="1.5" strokeLinecap="round" />
                      </svg>
                    </button>
                  </header>
                  <div className="column__cards">
                    {tasks.map((task) => (
                      <article
                        key={task.id}
                        className={`card${drag?.task.id === task.id ? ' card--dragging' : ''}`}
                        tabIndex={0}
                        aria-label={`${task.code}: ${task.title}`}
                        onPointerDown={(event) => onCardPointerDown(event, task)}
                        onPointerMove={onCardPointerMove}
                        onPointerUp={(event) => endDrag(event, true)}
                        onPointerCancel={(event) => endDrag(event, false)}
                        onClick={() => {
                          if (!justDragged.current) setEditing({ task, status: task.status })
                        }}
                        onKeyDown={(event) => {
                          if (event.key === 'Enter' && event.target === event.currentTarget) {
                            event.preventDefault()
                            setEditing({ task, status: task.status })
                          }
                        }}
                      >
                        <TaskCard
                          task={task}
                          onEdit={() => setEditing({ task, status: task.status })}
                          onDelete={() => board.deleteTask(task).catch(report)}
                        />
                      </article>
                    ))}
                    {board.isLoaded && board.tasks.length === 0 && status === columns[0] && (
                      <p className="empty">This board is empty. Add a task, or press Reset for the demo tasks.</p>
                    )}
                  </div>
                </section>
              )
            })}
            {joined && <RemoteCursors joined={joined} tasks={board.tasks} columns={columns} />}
          </div>
        </div>
      </main>

      {drag && (
        <div ref={placeGhost} className="card card--ghost" aria-hidden>
          <TaskCard task={drag.task} />
        </div>
      )}

      {editing && (
        <TaskModal
          task={editing.task}
          status={editing.status}
          onSave={(input) => (editing.task ? board.editTask(editing.task, input) : board.createTask(input))}
          onDelete={editing.task && (() => board.deleteTask(editing.task!))}
          // A write that ends after its dialog was dismissed leaves the dialog opened since alone.
          onClose={() => setEditing((current) => (current === editing ? undefined : current))}
        />
      )}
      {isCodeOpen && <CodeDrawer onClose={() => setIsCodeOpen(false)} />}
      {notice && (
        <div className="toast" role="status">
          {notice}
        </div>
      )}
    </div>
  )
}

function statusAt(x: number, y: number): Status | null {
  const column = document.elementFromPoint(x, y)?.closest<HTMLElement>('[data-status]')
  return (column?.dataset.status as Status | undefined) ?? null
}

function Header({
  boardId,
  joined,
  isLive,
  theme,
  onToggleTheme,
  onOpenBoard,
  onOpenCode,
  onReset,
}: {
  boardId: string
  joined: Joined | undefined
  isLive: boolean
  theme: 'light' | 'dark'
  onToggleTheme: () => void
  onOpenBoard: (boardId: string) => void
  onOpenCode: () => void
  onReset: () => void
}) {
  const [copied, setCopied] = useState(false)
  async function copyLink() {
    try {
      await navigator.clipboard.writeText(location.href)
      setCopied(true)
      setTimeout(() => setCopied(false), 1500)
    } catch {
      prompt('Copy this link:', location.href)
    }
  }
  return (
    <header className="header">
      <div className="header__group">
        <span className="brand-mark" aria-hidden>
          T
        </span>
        <span className="brand">Telefunc Kanban</span>
        <span className="separator" aria-hidden>
          /
        </span>
        {boardId === 'public' ? (
          <>
            <span className="board-name">Public</span>
            <button
              type="button"
              className="button button--ghost"
              title="New private board"
              onClick={() => onOpenBoard(crypto.randomUUID())}
            >
              + Private
            </button>
          </>
        ) : (
          <>
            <span className="board-name" title={boardId}>
              {boardId.slice(0, 8)}
            </span>
            <button type="button" className="button button--ghost" onClick={copyLink}>
              {copied ? 'Copied' : 'Copy link'}
            </button>
            <button type="button" className="button button--ghost" onClick={() => onOpenBoard('public')}>
              Public
            </button>
          </>
        )}
      </div>
      <div className="header__group header__group--end">
        <div className="presence">
          <LiveStatus joined={joined} isLive={isLive} />
          {joined && <Avatars joined={joined} />}
        </div>
        <span className="divider" aria-hidden />
        <button type="button" className="button button--ghost" onClick={onOpenCode}>
          <span className="code-glyph" aria-hidden>
            {'</>'}
          </span>
          Code
        </button>
        <button type="button" className="button button--ghost" onClick={onReset}>
          Reset
        </button>
        <button
          type="button"
          className="icon-button"
          aria-label={theme === 'dark' ? 'Switch to light mode' : 'Switch to dark mode'}
          onClick={onToggleTheme}
        >
          {theme === 'dark' ? (
            <svg width="15" height="15" viewBox="0 0 16 16" aria-hidden>
              <circle cx="8" cy="8" r="3" fill="currentColor" />
              <path
                d="M8 1v2M8 13v2M1 8h2M13 8h2M3 3l1.4 1.4M11.6 11.6L13 13M3 13l1.4-1.4M11.6 4.4L13 3"
                stroke="currentColor"
                strokeWidth="1.4"
                strokeLinecap="round"
              />
            </svg>
          ) : (
            <svg width="15" height="15" viewBox="0 0 16 16" aria-hidden>
              <path d="M13.5 9.5A5.5 5.5 0 0 1 6.5 2.5a5.5 5.5 0 1 0 7 7z" fill="currentColor" />
            </svg>
          )}
        </button>
      </div>
    </header>
  )
}

function LiveStatus({ joined, isLive }: { joined: Joined | undefined; isLive: boolean }) {
  const subscribe = (onChange: () => void) => joined?.me.onChange(onChange) ?? (() => {})
  const isConnected = useSyncExternalStore(subscribe, () => joined?.me.isConnected ?? false)
  if (isLive && isConnected) return <span className="live live--on">Live</span>
  return <span className="live">{joined ? 'Reconnecting…' : 'Connecting…'}</span>
}
