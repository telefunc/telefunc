export { Board }

import { DndContext, DragOverlay, useDroppable } from '@dnd-kit/core'
import {
  SortableContext,
  defaultAnimateLayoutChanges,
  useSortable,
  verticalListSortingStrategy,
  type AnimateLayoutChanges,
} from '@dnd-kit/sortable'
import { CSS } from '@dnd-kit/utilities'
import { useCallback, useEffect, useMemo, useRef, useState, useSyncExternalStore, type ReactNode } from 'react'
import { STATUSES, STATUS_LABELS, LIMITS, type Peer, type Status, type Task, type TaskInput } from './board'
import { Connection, RoomBar } from './RoomBar'
import { newBoard } from './utils/openBoard'
import { usePeople, RemoteCursors, useEditingByTask, useRoom, type Joined, type RoomStatus } from './Presence'
import { TaskCard } from './TaskCard'
import { TaskModal, errorMessage } from './TaskModal'
import { useBoard } from './useBoard'
import { cursorAt } from './utils/cursorAt'
import { dropAnimation, useBoardDnd } from './utils/useBoardDnd'
import { settle, useFlipCards } from './utils/useFlipCards'

type Filter = 'board' | Status
type Editing = { taskId: string | undefined; status: Status; fallbackTask?: Task }
type Notice = { message: string; undo?: () => void }

function Board({ boardId }: { boardId: string }) {
  const board = useBoard(boardId)
  const room = useRoom(boardId)
  const joined = room.joined
  const editingByTask = useEditingByTask(joined)
  const [filter, setFilter] = useState<Filter>('board')
  const [editing, setEditing] = useState<Editing>()
  const [notice, setNotice] = useState<Notice>()
  const area = useRef<HTMLDivElement>(null)
  const lastPointer = useRef({ clientX: 0, clientY: 0 })

  const grab = useRef({ x: 0.5, y: 0.5 })
  const dnd = useBoardDnd({
    tasks: board.tasks,
    onStart: (id) => {
      const cursor = cursorAt(area.current, lastPointer.current)
      if (cursor) joined?.me.updatePresence({ cursor, draggingId: id, drag: { grab: grab.current } })
    },
    onMove: (task, status, position) => {
      joined?.me.updatePresence({ draggingId: undefined, drag: { id: task.id, status, position } })
      void runAction(() => board.moveTask(task, status, position))
    },
    onFinish: () => joined?.me.updatePresence({ draggingId: undefined, drag: undefined }),
  })

  const { registerCard, registerColumn, showDrags } = useFlipCards(dnd.displayedTasks, dnd.activeId, filter)
  const columns = filter === 'board' ? STATUSES : [filter]
  const shownCount = dnd.displayedTasks.filter((task) => columns.includes(task.status)).length
  const editingTask = editing?.taskId
    ? (board.tasks.find((t) => t.id === editing.taskId) ?? editing.fallbackTask)
    : undefined

  const closeNotice = useCallback(() => setNotice(undefined), [])

  async function runAction(action: () => Promise<void>) {
    try {
      await action()
    } catch (err) {
      setNotice({ message: errorMessage(err) })
    }
  }

  async function resetBoard() {
    await board.resetBoard()
    setNotice({ message: 'Board reset' })
  }

  async function deleteTask(task: Task) {
    await board.deleteTask(task)
    const undo = () => void runAction(() => board.restoreTask(task))
    setNotice({ message: `${task.code} deleted`, undo })
  }

  return (
    <div className="app">
      <BoardHeader
        joined={joined}
        name={board.name}
        onRename={(name) => void runAction(() => board.rename(name))}
        onReset={() => void runAction(resetBoard)}
        status={
          <LiveStatus
            joined={joined}
            roomStatus={room.status}
            onRetryRoom={room.retry}
            isBoardLoadError={board.isRefetchError}
            onRetryBoard={board.retryLoad}
          />
        }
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
              {value === 'board' && 'All'}
              {value !== 'board' && STATUS_LABELS[value]}
            </button>
          ))}
        </div>
        <div className="view-bar__end">
          <span className="task-count">
            {board.isLoaded && `${shownCount} task`}
            {board.isLoaded && shownCount !== 1 && 's'}
          </span>
          <button
            type="button"
            aria-label="New task"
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
          onPointerDown={(event) => {
            if (event.target instanceof Element) {
              const card = event.target.closest('article')?.getBoundingClientRect()
              if (card)
                grab.current = {
                  x: (event.clientX - card.left) / card.width,
                  y: (event.clientY - card.top) / card.height,
                }
            }
            lastPointer.current = { clientX: event.clientX, clientY: event.clientY }
          }}
          onPointerMove={(event) => {
            lastPointer.current = { clientX: event.clientX, clientY: event.clientY }
            const cursor = cursorAt(area.current, event)
            if (cursor) joined?.me.updatePresence({ cursor })
          }}
          onPointerLeave={() => {
            if (dnd.activeId === null) {
              joined?.me.updatePresence({ cursor: undefined, draggingId: undefined, drag: undefined })
            }
          }}
        >
          <DndContext {...dnd.dndProps} autoScroll={{ interval: 16 }}>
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
                    editingByTask={editingByTask}
                    registerCard={registerCard}
                    registerColumn={registerColumn}
                  />
                ))}
                {joined && <RemoteCursors joined={joined} columns={columns} showDrags={showDrags} />}
              </div>
            )}
            <DragOverlay dropAnimation={dropAnimation()}>
              {dnd.activeTask ? (
                <div className="card card--ghost">
                  <TaskCard task={dnd.activeTask} editors={editingByTask.get(dnd.activeTask.id)} />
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
          onDelete={editingTask && (() => deleteTask(editingTask))}
          onDismissedError={(message) => setNotice({ message })}
          // A write that ends after its dialog was dismissed leaves the dialog opened since alone.
          onClose={() => setEditing((current) => (current === editing ? undefined : current))}
        />
      )}
      {notice && <Toast notice={notice} onClose={closeNotice} />}
    </div>
  )
}

function Toast({ notice, onClose }: { notice: Notice; onClose: () => void }) {
  const { message, undo } = notice
  useEffect(() => {
    const timer = setTimeout(onClose, 6000)
    return () => clearTimeout(timer)
  }, [notice, onClose])
  return (
    <div className="toast" role="status">
      {message}
      {undo && (
        <button
          type="button"
          onClick={() => {
            onClose()
            undo()
          }}
        >
          Undo
        </button>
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
  editingByTask,
  registerCard,
  registerColumn,
}: {
  status: Status
  tasks: Task[]
  isLoaded: boolean
  isEmptyBoard: boolean
  onNewTask: () => void
  onEdit: (task: Task) => void
  editingByTask: ReadonlyMap<string, Peer[]>
  registerCard: (id: string, el: HTMLElement | null) => void
  registerColumn: (status: Status, el: HTMLElement | null) => void
}) {
  const { setNodeRef, isOver } = useDroppable({ id: status })
  // The same list until its cards change: dnd-kit doesn't slide the cards of a new one.
  const cards = tasks.map((task) => task.id).join()
  const ids = useMemo(() => cards.split(',').filter(Boolean), [cards])
  const cardsRef = useCallback((el: HTMLElement | null) => registerColumn(status, el), [registerColumn, status])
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
      <SortableContext items={ids} strategy={verticalListSortingStrategy}>
        <div ref={cardsRef} className="column__cards">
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
                  onEdit={onEdit}
                  registerCard={registerCard}
                />
              ))}
          {isEmptyBoard && <p className="empty">Add your first task with the + above.</p>}
        </div>
      </SortableContext>
    </section>
  )
}

/** The cards also slide where one's own drag enters or leaves their column. */
const animateLayoutChanges: AnimateLayoutChanges = (args) => defaultAnimateLayoutChanges({ ...args, wasDragging: true })

function SortableCard({
  task,
  editors,
  onEdit,
  registerCard,
}: {
  task: Task
  editors: readonly Peer[] | undefined
  onEdit: (task: Task) => void
  registerCard: (id: string, el: HTMLElement | null) => void
}) {
  const { attributes, listeners, setNodeRef, transform, transition, isDragging } = useSortable({
    id: task.id,
    animateLayoutChanges,
    transition: settle,
  })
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
      onClick={() => onEdit(task)}
      {...attributes}
      {...listeners}
      onKeyDown={(event) => {
        listeners?.onKeyDown(event)
        if (event.key !== 'Enter' || event.target !== event.currentTarget || isDragging) return
        event.preventDefault()
        onEdit(task)
      }}
    >
      <TaskCard task={task} editors={editors} />
    </article>
  )
}

type TitleProps = {
  name: string
  onRename: (name: string) => void
  onReset: () => void
}

function BoardHeader({ joined, status, ...props }: TitleProps & { joined?: Joined; status: ReactNode }) {
  const title = <BoardTitle {...props} />
  const link = new URL(location.href)
  link.searchParams.delete('theme')
  return (
    <RoomBar
      title={title}
      status={status}
      people={usePeople(joined)}
      link={link.href}
      access="Anyone with the link can edit this board."
    />
  )
}

function BoardTitle({ name, onRename, onReset }: TitleProps) {
  const [editing, setEditing] = useState(false)
  const menu = useRef<HTMLDivElement>(null)
  if (editing)
    return (
      <input
        autoFocus
        aria-label="Board name"
        defaultValue={name}
        maxLength={LIMITS.name}
        onFocus={(event) => event.target.select()}
        onKeyDown={(event) => {
          if (event.key === 'Escape') event.currentTarget.value = name
          if (event.key === 'Enter' || event.key === 'Escape') event.currentTarget.blur()
        }}
        onBlur={(event) => {
          const value = event.target.value.trim()
          if (value && value !== name) onRename(value)
          setEditing(false)
        }}
      />
    )
  return (
    <>
      <button className="board-title" popoverTarget="board-menu">
        <span>{name}</span>
        <svg viewBox="0 0 24 24" aria-hidden>
          <path d="m6 9 6 6 6-6" />
        </svg>
      </button>
      <div id="board-menu" className="room-menu" ref={menu} popover="auto" onClick={() => menu.current?.hidePopover()}>
        <button onClick={() => setEditing(true)}>Rename board</button>
        <button onClick={newBoard}>New board</button>
        <button
          onClick={() => {
            if (confirm('Replace all tasks on this board with the original tasks?')) onReset()
          }}
        >
          Reset board
        </button>
      </div>
    </>
  )
}

function LiveStatus({
  joined,
  roomStatus,
  isBoardLoadError,
  onRetryRoom,
  onRetryBoard,
}: {
  joined: Joined | undefined
  roomStatus: RoomStatus
  isBoardLoadError: boolean
  onRetryRoom: () => void
  onRetryBoard: () => void
}) {
  const subscribe = useCallback((onChange: () => void) => joined?.me.onChange(onChange) ?? (() => {}), [joined])
  const isConnected = useSyncExternalStore(subscribe, () => joined?.me.isConnected ?? false)
  if (roomStatus === 'error') return <Connection message="Connection lost" retry={onRetryRoom} />
  if (isBoardLoadError) return <Connection message="Refresh failed" retry={onRetryBoard} />
  if (roomStatus === 'reconnecting' || (joined && isConnected === false)) return <Connection />
  return null
}
