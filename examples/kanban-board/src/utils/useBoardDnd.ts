export { useBoardDnd, dropAnimation }

import {
  KeyboardSensor,
  MouseSensor,
  TouchSensor,
  closestCenter,
  closestCorners,
  defaultDropAnimationSideEffects,
  useSensor,
  useSensors,
  type CollisionDetection,
  type DragEndEvent,
  type DragOverEvent,
  type DragStartEvent,
  type DropAnimation,
} from '@dnd-kit/core'
import { arrayMove, sortableKeyboardCoordinates } from '@dnd-kit/sortable'
import { useCallback, useRef, useState } from 'react'
import { STATUSES, type Status, type Task } from '../board'

// Enter opens the card.
const keyboardCodes = { start: ['Space'], cancel: ['Escape'], end: ['Space'] }

function dropAnimation(): DropAnimation | null {
  if (matchMedia('(prefers-reduced-motion: reduce)').matches) return null
  return {
    duration: 200,
    easing: 'ease-out',
    sideEffects: defaultDropAnimationSideEffects({ styles: { active: { opacity: '0' } } }),
  }
}

/** Manages dnd-kit sensors, cross-column collision detection, live drag preview order, and midpoint drops. */
function useBoardDnd({
  tasks,
  onStart,
  onMove,
  onFinish,
}: {
  tasks: Task[]
  onStart: (taskId: string) => void
  onMove: (task: Task, status: Status, position: number) => void
  onFinish: () => void
}) {
  const [activeId, setActiveId] = useState<string | null>(null)
  const [dragOrder, setDragOrder] = useState<Task[] | null>(null)

  const sensors = useSensors(
    useSensor(MouseSensor, { activationConstraint: { distance: 4 } }),
    // A short press picks a card up, as a swipe scrolls the board
    useSensor(TouchSensor, { activationConstraint: { delay: 200, tolerance: 8 } }),
    useSensor(KeyboardSensor, { coordinateGetter: sortableKeyboardCoordinates, keyboardCodes }),
  )

  const displayedTasks = dragOrder ?? tasks
  const displayedTasksRef = useRef(displayedTasks)
  displayedTasksRef.current = displayedTasks
  const activeTask = activeId ? displayedTasks.find((t) => t.id === activeId) : undefined

  // Choose the column by horizontal band so vertical reflow during cross-column drags never oscillates.
  const collisionDetection = useCallback<CollisionDetection>((args) => {
    const columnContainers = args.droppableContainers.filter((c) => isStatus(String(c.id)))
    if (columnContainers.length === 0) return closestCorners(args)

    const x = args.pointerCoordinates?.x ?? args.collisionRect.left + args.collisionRect.width / 2
    let bestColumn = columnContainers[0]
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

  function finishDrag() {
    setActiveId(null)
    setDragOrder(null)
  }

  function onDragStart({ active }: DragStartEvent) {
    const id = String(active.id)
    setActiveId(id)
    setDragOrder([...tasks])
    onStart(id)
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
      const moving = current[activeIndex]
      const overTask = isStatus(overId) ? undefined : current.find((t) => t.id === overId)
      const targetStatus: Status = overTask ? overTask.status : isStatus(overId) ? overId : moving.status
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
    const original = tasks.find((t) => t.id === id)
    const finalList = dragOrder
    finishDrag()

    if (original === undefined || finalList === null) return onFinish()
    const moved = finalList.find((t) => t.id === id)
    if (moved === undefined) return onFinish()
    let columnTasks = finalList.filter((t) => t.status === moved.status)
    let newIndex = columnTasks.findIndex((t) => t.id === id)
    if (overId && overId !== id) {
      const overIndex = columnTasks.findIndex((t) => t.id === overId)
      if (overIndex >= 0 && newIndex >= 0 && overIndex !== newIndex) {
        columnTasks = arrayMove(columnTasks, newIndex, overIndex)
        newIndex = overIndex
      }
    }
    const oldColumn = tasks.filter((t) => t.status === original.status)
    const oldIndex = oldColumn.findIndex((t) => t.id === id)
    if (moved.status === original.status && newIndex === oldIndex) return onFinish()

    onMove(original, moved.status, positionAt(columnTasks, newIndex))
  }

  return {
    activeId,
    activeTask,
    displayedTasks,
    dndProps: {
      sensors,
      collisionDetection,
      onDragStart,
      onDragOver,
      onDragEnd,
      onDragCancel() {
        finishDrag()
        onFinish()
      },
    },
  }
}

function isStatus(id: string): id is Status {
  return (STATUSES as readonly string[]).includes(id)
}

function positionAt(columnTasks: Task[], index: number): number {
  const before = columnTasks[index - 1]?.position
  const after = columnTasks[index + 1]?.position
  if (before !== undefined && after !== undefined) return (before + after) / 2
  if (before !== undefined) return before + 1000
  if (after !== undefined) return after - 1000
  return Date.now()
}
