export { Board }

import {
  DndContext,
  DragOverlay,
  KeyboardSensor,
  PointerSensor,
  closestCenter,
  closestCorners,
  defaultDropAnimationSideEffects,
  useDroppable,
  useSensor,
  useSensors,
  type CollisionDetection,
  type DragEndEvent,
  type DragOverEvent,
  type DragStartEvent,
  type DropAnimation,
} from '@dnd-kit/core'
import {
  SortableContext,
  arrayMove,
  sortableKeyboardCoordinates,
  useSortable,
  verticalListSortingStrategy,
} from '@dnd-kit/sortable'
import { CSS } from '@dnd-kit/utilities'
import { useCallback, useEffect, useLayoutEffect, useMemo, useRef, useState, useSyncExternalStore } from 'react'
import { STATUSES, STATUS_LABELS, type Cursor, type Status, type Task } from './board'
import { useBoard } from './useBoard'
import { Avatars, RemoteCursors, cursorPublisher, useRoom, type Joined } from './Presence'
import { TaskCard } from './TaskCard'
import { TaskModal, errorMessage } from './TaskModal'
import { CodeDrawer } from './CodeDrawer'

type Filter = 'board' | Status
type Editing = { task: Task | undefined; status: Status }

const DROP_ANIMATION: DropAnimation = {
  duration: 200,
  easing: 'cubic-bezier(0.23, 1, 0.32, 1)',
  sideEffects: defaultDropAnimationSideEffects({ styles: { active: { opacity: '0.4' } } }),
}

function isStatus(id: string): id is Status {
  return (STATUSES as readonly string[]).includes(id)
}

/** Fractional midpoint position between neighbors at `index` in a column (writes one row in D1). */
function positionAt(columnTasks: Task[], index: number): number {
  const before = columnTasks[index - 1]?.position
  const after = columnTasks[index + 1]?.position
  if (before !== undefined && after !== undefined) return (before + after) / 2
  if (before !== undefined) return before + 1000
  if (after !== undefined) return after - 1000
  return Date.now()
}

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
  const [activeId, setActiveId] = useState<string | null>(null)
  const [dragOrder, setDragOrder] = useState<Task[] | null>(null)
  const area = useRef<HTMLDivElement>(null)
  const cardEls = useRef(new Map<string, HTMLElement>())
  const cardRects = useRef(new Map<string, { left: number; top: number }>())
  const wasDragging = useRef(false)
  const lastPointer = useRef({ clientX: 0, clientY: 0 })
  const publisher = useMemo(() => joined && cursorPublisher(joined), [joined])
  useEffect(() => () => publisher?.stop(), [publisher])

  const sensors = useSensors(
    useSensor(PointerSensor, { activationConstraint: { distance: 4 } }),
    useSensor(KeyboardSensor, { coordinateGetter: sortableKeyboardCoordinates }),
  )

  const displayedTasks = dragOrder ?? board.tasks
  const displayedTasksRef = useRef(displayedTasks)
  displayedTasksRef.current = displayedTasks
  const activeTask = activeId ? displayedTasks.find((t) => t.id === activeId) : undefined
  const columns = filter === 'board' ? STATUSES : [filter]
  const shownCount = displayedTasks.filter((task) => columns.includes(task.status)).length

  const registerCard = useCallback((id: string, el: HTMLElement | null) => {
    if (el) cardEls.current.set(id, el)
    else cardEls.current.delete(id)
  }, [])

  // Pick the column strictly by horizontal band (invariant to cards moving vertically), then the closest card inside it.
  // Using raw closestCorners across all columns oscillates when moving a card changes column heights (React error #185).
  const detectCollision = useCallback<CollisionDetection>((args) => {
    const columnContainers = args.droppableContainers.filter((c) => isStatus(String(c.id)))
    if (columnContainers.length === 0) return closestCorners(args)

    const x = args.pointerCoordinates?.x ?? args.collisionRect.left + args.collisionRect.width / 2
    let bestColumn = columnContainers[0]!
    let bestDistance = Infinity
    for (const column of columnContainers) {
      const rect = args.droppableRects.get(column.id)
      if (!rect) continue
      const distance = Math.max(0, rect.left - x, x - rect.right)
      if (distance < bestDistance) {
        bestDistance = distance
        bestColumn = column
      }
    }
    const targetStatus = bestColumn.id as Status
    const taskIds = new Set(displayedTasksRef.current.filter((t) => t.status === targetStatus).map((t) => t.id))
    const cardsInColumn = args.droppableContainers.filter((c) => taskIds.has(String(c.id)))
    if (cardsInColumn.length === 0) return [{ id: targetStatus }]
    const cardHits = closestCenter({ ...args, droppableContainers: cardsInColumn })
    return cardHits.length > 0 ? cardHits : [{ id: targetStatus }]
  }, [])

  // Smooth FLIP animation for remote live updates from other tabs (dnd-kit animates local drags).
  useLayoutEffect(() => {
    const boardEl = area.current
    if (!boardEl) return
    if (activeId) {
      wasDragging.current = true
      return
    }
    const skipFlip = wasDragging.current || window.matchMedia('(prefers-reduced-motion: reduce)').matches
    wasDragging.current = false
    const boardRect = boardEl.getBoundingClientRect()
    const nextRects = new Map<string, { left: number; top: number }>()
    for (const [id, el] of cardEls.current) {
      const rect = el.getBoundingClientRect()
      const next = { left: rect.left - boardRect.left, top: rect.top - boardRect.top }
      nextRects.set(id, next)
      if (skipFlip) continue
      const prev = cardRects.current.get(id)
      if (!prev) continue
      const dx = prev.left - next.left
      const dy = prev.top - next.top
      if (Math.abs(dx) > 1 || Math.abs(dy) > 1) {
        el.animate([{ transform: `translate3d(${dx}px, ${dy}px, 0)` }, { transform: 'translate3d(0, 0, 0)' }], {
          duration: 220,
          easing: 'cubic-bezier(0.23, 1, 0.32, 1)',
        })
      }
    }
    cardRects.current = nextRects
  }, [board.tasks, activeId, filter])

  useEffect(() => {
    if (!notice) return
    const timer = setTimeout(() => setNotice(undefined), 4000)
    return () => clearTimeout(timer)
  }, [notice])

  /** Where the pointer is, in the column under it or the nearest one: a peer may show other columns, or none. */
  function cursorAt(event: { clientX: number; clientY: number }, draggingId: string | null): Cursor | null {
    const boardEl = area.current
    if (!boardEl) return null
    const shown = [...boardEl.querySelectorAll<HTMLElement>(':scope > [data-status]')]
    if (shown.length === 0) return null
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
      y: Math.max(0, Math.round(event.clientY - rect.top)),
      draggingId,
    }
  }

  function report(err: unknown) {
    setNotice(errorMessage(err))
  }

  function onDragStart({ active }: DragStartEvent) {
    const id = String(active.id)
    setActiveId(id)
    setDragOrder([...board.tasks])
    const cursor = cursorAt(lastPointer.current, id)
    if (cursor) publisher?.flush(cursor)
  }

  function onDragOver({ active, over }: DragOverEvent) {
    if (!over) return
    const activeTaskId = String(active.id)
    const overId = String(over.id)
    if (activeTaskId === overId) return

    setDragOrder((current) => {
      if (!current) return current
      const activeIndex = current.findIndex((t) => t.id === activeTaskId)
      if (activeIndex < 0) return current
      const moving = current[activeIndex]!
      const overTask = isStatus(overId) ? undefined : current.find((t) => t.id === overId)
      const targetStatus: Status = overTask ? overTask.status : isStatus(overId) ? overId : moving.status

      // Intra-column reordering is animated by SortableContext without mutating items (mutating here causes React #185 loops).
      if (moving.status === targetStatus) return current

      const next = current.filter((t) => t.id !== activeTaskId)
      const moved: Task = { ...moving, status: targetStatus }
      if (overTask) {
        const insertAt = next.findIndex((t) => t.id === overTask.id)
        const isBelow =
          active.rect.current.translated && active.rect.current.translated.top > over.rect.top + over.rect.height / 2
        next.splice(insertAt + (isBelow ? 1 : 0), 0, moved)
      } else {
        next.push(moved)
      }
      return next
    })
  }

  function onDragEnd({ active, over }: DragEndEvent) {
    const id = String(active.id)
    const overId = over ? String(over.id) : null
    const original = board.tasks.find((t) => t.id === id)
    const finalList = dragOrder
    setActiveId(null)
    setDragOrder(null)
    const cursor = cursorAt(lastPointer.current, null)
    if (cursor) publisher?.flush(cursor)

    if (!original || !finalList) return
    const moved = finalList.find((t) => t.id === id)
    if (!moved) return
    let columnTasks = finalList.filter((t) => t.status === moved.status)
    let newIndex = columnTasks.findIndex((t) => t.id === id)
    if (overId && overId !== id) {
      const overIndex = columnTasks.findIndex((t) => t.id === overId)
      if (overIndex >= 0 && newIndex >= 0 && overIndex !== newIndex) {
        columnTasks = arrayMove(columnTasks, newIndex, overIndex)
        newIndex = overIndex
      }
    }
    const oldColumn = board.tasks.filter((t) => t.status === original.status)
    const oldIndex = oldColumn.findIndex((t) => t.id === id)
    if (moved.status === original.status && newIndex === oldIndex) return

    const nextPosition = positionAt(columnTasks, newIndex)
    board.moveTask(original, moved.status, nextPosition).catch(report)
  }

  function onDragCancel() {
    setActiveId(null)
    setDragOrder(null)
    const cursor = cursorAt(lastPointer.current, null)
    if (cursor) publisher?.flush(cursor)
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
        <div className="view-bar__end">
          <span className="issue-count">{board.isLoaded ? `${shownCount} issues` : '\u00a0'}</span>
          <button
            type="button"
            className="button button--primary"
            onClick={() => setEditing({ task: undefined, status: filter === 'board' ? 'backlog' : filter })}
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
            const cursor = cursorAt(event, activeId)
            if (cursor) publisher?.move(cursor)
          }}
        >
          <DndContext
            sensors={sensors}
            collisionDetection={detectCollision}
            onDragStart={onDragStart}
            onDragOver={onDragOver}
            onDragEnd={onDragEnd}
            onDragCancel={onDragCancel}
          >
            <div ref={area} className={`board board--${columns.length === 1 ? 'single' : 'all'}`}>
              {columns.map((status) => (
                <Column
                  key={status}
                  status={status}
                  tasks={displayedTasks.filter((task) => task.status === status)}
                  isLoaded={board.isLoaded}
                  isEmptyBoard={board.isLoaded && displayedTasks.length === 0 && status === columns[0]}
                  onNewTask={() => setEditing({ task: undefined, status })}
                  onEdit={(task) => setEditing({ task, status: task.status })}
                  onDelete={(task) => board.deleteTask(task).catch(report)}
                  registerCard={registerCard}
                />
              ))}
              {joined && <RemoteCursors joined={joined} tasks={board.tasks} columns={columns} />}
            </div>
            <DragOverlay dropAnimation={DROP_ANIMATION}>
              {activeTask ? (
                <div className="card card--ghost">
                  <TaskCard task={activeTask} />
                </div>
              ) : null}
            </DragOverlay>
          </DndContext>
        </div>
      </main>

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

const SKELETON_COUNTS: Record<Status, number> = { backlog: 4, in_progress: 4, in_review: 4, done: 4 }

function Column({
  status,
  tasks,
  isLoaded,
  isEmptyBoard,
  onNewTask,
  onEdit,
  onDelete,
  registerCard,
}: {
  status: Status
  tasks: Task[]
  isLoaded: boolean
  isEmptyBoard: boolean
  onNewTask: () => void
  onEdit: (task: Task) => void
  onDelete: (task: Task) => void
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
            ? Array.from({ length: SKELETON_COUNTS[status] }, (_, i) => (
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
  onEdit,
  onDelete,
  registerCard,
}: {
  task: Task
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
  const style = {
    transform: CSS.Transform.toString(transform),
    transition,
  }
  return (
    <article
      ref={combinedRef}
      style={style}
      className={`card${isDragging ? ' card--slot' : ''}`}
      aria-label={`${task.code}: ${task.title}`}
      onClick={onEdit}
      {...attributes}
      {...listeners}
    >
      <TaskCard task={task} onEdit={onEdit} onDelete={onDelete} />
    </article>
  )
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
          <LiveStatus joined={joined} isLive={isLive} />
          {joined ? <Avatars joined={joined} /> : <span className="avatar avatar--placeholder" aria-hidden />}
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

function LiveStatus({ joined, isLive }: { joined: Joined | undefined; isLive: boolean }) {
  const subscribe = useCallback((onChange: () => void) => joined?.me.onChange(onChange) ?? (() => {}), [joined])
  const isConnected = useSyncExternalStore(subscribe, () => joined?.me.isConnected ?? false)
  const hadConnection = useRef(false)
  if (isLive && isConnected) hadConnection.current = true
  // Keep label steady as "Live" during initial connect so the pill never shifts width; show "Offline" only after a drop.
  const isOffline = hadConnection.current && !isConnected
  return (
    <span className={`live${isLive && isConnected ? ' live--on' : isOffline ? ' live--off' : ''}`}>
      {isOffline ? 'Offline' : 'Live'}
    </span>
  )
}
