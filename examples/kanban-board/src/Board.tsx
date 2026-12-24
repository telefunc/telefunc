export { Board }

import { DndContext, DragOverlay, useDroppable } from '@dnd-kit/core'
import { SortableContext, useSortable, verticalListSortingStrategy } from '@dnd-kit/sortable'
import { CSS } from '@dnd-kit/utilities'
import { useCallback, useEffect, useRef, useState, useSyncExternalStore } from 'react'
import { STATUSES, STATUS_LABELS, type Peer, type Status, type Task, type TaskInput } from './board'
import { CodeDrawer } from './CodeDrawer'
import { Avatars, RemoteCursors, useEditingByTask, useRoom, type Joined, type RoomStatus } from './Presence'
import { TaskCard } from './TaskCard'
import { TaskModal, errorMessage } from './TaskModal'
import { useBoard } from './useBoard'
import { cursorAt } from './utils/cursorAt'
import { DROP_ANIMATION, useBoardDnd } from './utils/useBoardDnd'
import { useFlipCards } from './utils/useFlipCards'

type Filter = 'board' | Status
type Editing = { taskId: string | undefined; status: Status; fallbackTask?: Task }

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
  const room = useRoom(boardId)
  const joined = room.joined
  const editingByTask = useEditingByTask(joined)
  const [filter, setFilter] = useState<Filter>('board')
  const [editing, setEditing] = useState<Editing>()
  const [isCodeOpen, setIsCodeOpen] = useState(false)
  const [notice, setNotice] = useState<string>()
  const area = useRef<HTMLDivElement>(null)
  const lastPointer = useRef({ clientX: 0, clientY: 0 })

  const dnd = useBoardDnd({
    tasks: board.tasks,
    onStart: (id) => {
      const cursor = cursorAt(area.current, lastPointer.current)
      joined?.me.updatePresence(cursor ? { cursor, draggingId: id } : { draggingId: id })
    },
    onMove: (task, status, position) => void runAction(() => board.moveTask(task, status, position)),
    onFinish: () => joined?.me.updatePresence({ draggingId: undefined }),
  })

  const registerCard = useFlipCards(area, board.tasks, dnd.activeId, filter)
  const columns = filter === 'board' ? STATUSES : [filter]
  const shownCount = dnd.displayedTasks.filter((task) => columns.includes(task.status)).length
  const editingTask = editing?.taskId
    ? (board.tasks.find((t) => t.id === editing.taskId) ?? editing.fallbackTask)
    : undefined

  useEffect(() => {
    if (!notice) return
    const timer = setTimeout(() => setNotice(undefined), 4000)
    return () => clearTimeout(timer)
  }, [notice])

  async function runAction(action: () => Promise<void>, successMessage?: string) {
    try {
      await action()
      if (successMessage) setNotice(successMessage)
    } catch (err) {
      setNotice(errorMessage(err))
    }
  }

  return (
    <div className="app">
      <Header
        boardId={boardId}
        joined={joined}
        roomStatus={room.status}
        onRetryRoom={room.retry}
        isBoardLoaded={board.isLoaded}
        isBoardLoadError={board.isLoadError || board.isRefetchError}
        onRetryBoard={board.retryLoad}
        theme={theme}
        onToggleTheme={onToggleTheme}
        onOpenBoard={onOpenBoard}
        onOpenCode={() => setIsCodeOpen(true)}
        onReset={() => void runAction(board.resetBoard, 'Demo tasks restored.')}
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
        <div className="view-bar__end">
          <span className="issue-count">{board.isLoaded ? `${shownCount} issues` : '\u00a0'}</span>
          <button
            type="button"
            className="button button--primary"
            onClick={() => setEditing({ taskId: undefined, status: filter === 'board' ? 'backlog' : filter })}
          >
            <svg width="12" height="12" viewBox="0 0 16 16" aria-hidden>
              <path d="M8 2.5v11M2.5 8h11" stroke="currentColor" strokeWidth="1.8" strokeLinecap="round" />
            </svg>
            New task
          </button>
        </div>
      </nav>
      <main className="main">
        <div
          className="board-scroll"
          onPointerMove={(event) => {
            lastPointer.current = { clientX: event.clientX, clientY: event.clientY }
            const cursor = cursorAt(area.current, event)
            if (cursor) joined?.me.updatePresence({ cursor })
          }}
          onPointerLeave={() => {
            if (!dnd.activeId) joined?.me.updatePresence({ cursor: undefined, draggingId: undefined })
          }}
        >
          <DndContext {...dnd.dndProps}>
            {board.isLoadError ? (
              <div className="board-error" role="alert">
                <span>Couldn't load the board. Check your connection and try again.</span>
                <button type="button" className="button button--subtle" onClick={board.retryLoad}>
                  Retry
                </button>
              </div>
            ) : (
              <div ref={area} className={`board board--${columns.length === 1 ? 'single' : 'all'}`}>
                {columns.map((status) => (
                  <Column
                    key={status}
                    status={status}
                    tasks={dnd.displayedTasks.filter((task) => task.status === status)}
                    isLoaded={board.isLoaded}
                    isEmptyBoard={board.isLoaded && dnd.displayedTasks.length === 0 && status === columns[0]}
                    onNewTask={() => setEditing({ taskId: undefined, status })}
                    onEdit={(task) => setEditing({ taskId: task.id, status: task.status, fallbackTask: task })}
                    onDelete={(task) => void runAction(() => board.deleteTask(task))}
                    editingByTask={editingByTask}
                    registerCard={registerCard}
                  />
                ))}
                {joined && <RemoteCursors joined={joined} tasks={board.tasks} columns={columns} />}
              </div>
            )}
            <DragOverlay dropAnimation={DROP_ANIMATION}>
              {dnd.activeTask ? (
                <div className="card card--ghost">
                  <TaskCard task={dnd.activeTask} />
                </div>
              ) : null}
            </DragOverlay>
          </DndContext>
        </div>
      </main>

      {editing && (
        <TaskModal
          task={editingTask}
          status={editing.status}
          joined={joined}
          editors={editingTask && editingByTask.get(editingTask.id)}
          onSave={(input) => (editingTask ? board.editTask(editingTask, input) : board.createTask(input as TaskInput))}
          onDelete={editingTask && (() => board.deleteTask(editingTask))}
          onDismissedError={setNotice}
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

function Column({
  status,
  tasks,
  isLoaded,
  isEmptyBoard,
  onNewTask,
  onEdit,
  onDelete,
  editingByTask,
  registerCard,
}: {
  status: Status
  tasks: Task[]
  isLoaded: boolean
  isEmptyBoard: boolean
  onNewTask: () => void
  onEdit: (task: Task) => void
  onDelete: (task: Task) => void
  editingByTask: ReadonlyMap<string, Peer[]>
  registerCard: (id: string, el: HTMLElement | null) => void
}) {
  const { setNodeRef, isOver } = useDroppable({ id: status })
  return (
    <section
      ref={setNodeRef}
      className={`column${isOver ? ' column--over' : ''}`}
      data-status={status}
      aria-label={STATUS_LABELS[status]}
    >
      <header className="column__header">
        <span className={`status-dot status-dot--${status}`} />
        {STATUS_LABELS[status]}
        <span className="column__count">{isLoaded ? tasks.length : '\u00a0'}</span>
        <button
          type="button"
          className="icon-button column__add"
          aria-label={`New task in ${STATUS_LABELS[status]}`}
          onClick={onNewTask}
        >
          <svg width="14" height="14" viewBox="0 0 16 16" aria-hidden>
            <path d="M8 3v10M3 8h10" stroke="currentColor" strokeWidth="1.5" strokeLinecap="round" />
          </svg>
        </button>
      </header>
      <SortableContext items={tasks.map((t) => t.id)} strategy={verticalListSortingStrategy}>
        <div className="column__cards">
          {!isLoaded
            ? Array.from({ length: 4 }, (_, i) => (
                <div key={i} className="card card--skeleton" aria-hidden>
                  <div className="skeleton skeleton--code" />
                  <div className="skeleton skeleton--title" />
                  <div className="skeleton skeleton--desc" />
                </div>
              ))
            : tasks.map((task) => (
                <SortableCard
                  key={task.id}
                  task={task}
                  editors={editingByTask.get(task.id)}
                  onEdit={() => onEdit(task)}
                  onDelete={() => onDelete(task)}
                  registerCard={registerCard}
                />
              ))}
          {isEmptyBoard && <p className="empty">This board is empty. Add a task, or press Reset for the demo tasks.</p>}
        </div>
      </SortableContext>
    </section>
  )
}

function SortableCard({
  task,
  editors,
  onEdit,
  onDelete,
  registerCard,
}: {
  task: Task
  editors: readonly Peer[] | undefined
  onEdit: () => void
  onDelete: () => void
  registerCard: (id: string, el: HTMLElement | null) => void
}) {
  const { attributes, listeners, setNodeRef, transform, transition, isDragging } = useSortable({ id: task.id })
  const combinedRef = useCallback(
    (el: HTMLElement | null) => {
      setNodeRef(el)
      registerCard(task.id, el)
    },
    [setNodeRef, registerCard, task.id],
  )
  return (
    <article
      ref={combinedRef}
      style={{ transform: CSS.Transform.toString(transform), transition }}
      className={`card${isDragging ? ' card--slot' : ''}`}
      aria-label={`${task.code}: ${task.title}`}
      onClick={onEdit}
      {...attributes}
      {...listeners}
    >
      <TaskCard task={task} editors={editors} onEdit={onEdit} onDelete={onDelete} />
    </article>
  )
}

function Header({
  boardId,
  joined,
  roomStatus,
  onRetryRoom,
  isBoardLoaded,
  isBoardLoadError,
  onRetryBoard,
  theme,
  onToggleTheme,
  onOpenBoard,
  onOpenCode,
  onReset,
}: {
  boardId: string
  joined: Joined | undefined
  roomStatus: RoomStatus
  onRetryRoom: () => void
  isBoardLoaded: boolean
  isBoardLoadError: boolean
  onRetryBoard: () => void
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
        <img src="/telefunc.svg" width="22" height="22" alt="" className="brand-logo" />
        <span className="brand">Telefunc</span>
        <span className="separator" aria-hidden>
          /
        </span>
        {boardId === 'public' ? (
          <>
            <span className="board-name">Public board</span>
            <button
              type="button"
              className="button button--subtle"
              title="Create a private board with its own link"
              onClick={() => onOpenBoard(crypto.randomUUID())}
            >
              <svg width="11" height="11" viewBox="0 0 16 16" aria-hidden>
                <path d="M8 2.5v11M2.5 8h11" stroke="currentColor" strokeWidth="1.7" strokeLinecap="round" />
              </svg>
              Private
            </button>
          </>
        ) : (
          <>
            <span className="board-name" title={boardId}>
              {boardId.slice(0, 8)}
            </span>
            <button type="button" className="button button--subtle" onClick={copyLink}>
              {copied ? 'Copied' : 'Share link'}
            </button>
            <button type="button" className="button button--ghost" onClick={() => onOpenBoard('public')}>
              Public
            </button>
          </>
        )}
      </div>
      <div className="header__group header__group--end">
        <div className="presence">
          <LiveStatus
            joined={joined}
            roomStatus={roomStatus}
            isBoardLoaded={isBoardLoaded}
            isBoardLoadError={isBoardLoadError}
            onRetryRoom={onRetryRoom}
            onRetryBoard={onRetryBoard}
          />
          {joined ? (
            <Avatars joined={joined} />
          ) : roomStatus !== 'error' ? (
            <span className="avatar avatar--placeholder" aria-hidden />
          ) : null}
        </div>
        <span className="divider" aria-hidden />
        <button type="button" className="button button--subtle" onClick={onOpenCode}>
          <svg width="13" height="13" viewBox="0 0 16 16" fill="none" aria-hidden>
            <path
              d="M5.5 4.5L2 8l3.5 3.5M10.5 4.5L14 8l-3.5 3.5M9 3l-2 10"
              stroke="currentColor"
              strokeWidth="1.4"
              strokeLinecap="round"
              strokeLinejoin="round"
            />
          </svg>
          Code
        </button>
        <button type="button" className="button button--subtle" onClick={onReset}>
          <svg width="13" height="13" viewBox="0 0 16 16" fill="none" aria-hidden>
            <path
              d="M3 8a5 5 0 1 0 1.4-3.5L3 6M3 3v3h3"
              stroke="currentColor"
              strokeWidth="1.4"
              strokeLinecap="round"
              strokeLinejoin="round"
            />
          </svg>
          Reset
        </button>
        <button
          type="button"
          className="icon-button icon-button--bordered"
          aria-label={theme === 'dark' ? 'Switch to light mode' : 'Switch to dark mode'}
          onClick={onToggleTheme}
        >
          {theme === 'dark' ? (
            <svg width="14" height="14" viewBox="0 0 16 16" aria-hidden>
              <circle cx="8" cy="8" r="3" fill="currentColor" />
              <path
                d="M8 1v2M8 13v2M1 8h2M13 8h2M3 3l1.4 1.4M11.6 11.6L13 13M3 13l1.4-1.4M11.6 4.4L13 3"
                stroke="currentColor"
                strokeWidth="1.4"
                strokeLinecap="round"
              />
            </svg>
          ) : (
            <svg width="14" height="14" viewBox="0 0 16 16" aria-hidden>
              <path d="M13.5 9.5A5.5 5.5 0 0 1 6.5 2.5a5.5 5.5 0 1 0 7 7z" fill="currentColor" />
            </svg>
          )}
        </button>
      </div>
    </header>
  )
}

function LiveStatus({
  joined,
  roomStatus,
  isBoardLoaded,
  isBoardLoadError,
  onRetryRoom,
  onRetryBoard,
}: {
  joined: Joined | undefined
  roomStatus: RoomStatus
  isBoardLoaded: boolean
  isBoardLoadError: boolean
  onRetryRoom: () => void
  onRetryBoard: () => void
}) {
  const subscribe = useCallback((onChange: () => void) => joined?.me.onChange(onChange) ?? (() => {}), [joined])
  const isConnected = useSyncExternalStore(subscribe, () => joined?.me.isConnected ?? false)
  const hadConnection = useRef(false)
  if (isBoardLoaded && roomStatus === 'connected' && isConnected) hadConnection.current = true

  if (roomStatus === 'error') {
    return (
      <>
        <span className="live live--error">Disconnected</span>
        <button type="button" className="button button--subtle live__retry" onClick={onRetryRoom}>
          Retry
        </button>
      </>
    )
  }

  if (isBoardLoadError) {
    return (
      <>
        <span className="live live--error">{isBoardLoaded ? 'Refresh failed' : 'Load failed'}</span>
        <button type="button" className="button button--subtle live__retry" onClick={onRetryBoard}>
          Retry
        </button>
      </>
    )
  }

  const isLive = isBoardLoaded && roomStatus === 'connected' && isConnected
  const isOffline = hadConnection.current && !isConnected
  return (
    <span className={`live${isLive ? ' live--on' : isOffline ? ' live--off' : ''}`}>
      {isLive ? 'Live' : isOffline ? 'Offline' : 'Connecting'}
    </span>
  )
}
