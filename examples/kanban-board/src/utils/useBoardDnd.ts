export { useBoardDnd, dropAnimation }

import {
  KeyboardSensor,
  MouseSensor,
  TouchSensor,
  defaultDropAnimationSideEffects,
  useSensor,
  useSensors,
  type CollisionDetection,
  type DragEndEvent,
  type DragMoveEvent,
  type DragStartEvent,
  type DropAnimation,
  type KeyboardCoordinateGetter,
} from '@dnd-kit/core'
import { useState } from 'react'
import { STATUSES, moveTo, type Place, type Status, type Task } from '../board'

// The gap between cards in .column__cards.
const gap = 8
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

/** One's own drag. The list has the card where a drop would put it, all the while. */
function useBoardDnd({
  tasks,
  onHold,
  onDrop,
  onCancel,
}: {
  tasks: Task[]
  onHold: (place: Place, byPointer: boolean) => void
  onDrop: (place: Place) => void
  onCancel: (id: string) => void
}) {
  const [place, setPlace] = useState<Place>()
  const sensors = useSensors(
    useSensor(MouseSensor, { activationConstraint: { distance: 4 } }),
    // A short press picks a card up, as a swipe scrolls the board
    useSensor(TouchSensor, { activationConstraint: { delay: 200, tolerance: 8 } }),
    useSensor(KeyboardSensor, { coordinateGetter: nextPlace, keyboardCodes }),
  )
  let displayedTasks = tasks
  if (place) displayedTasks = moveTo(tasks, place)

  function hold(next: Place, activatorEvent: Event) {
    setPlace(next)
    onHold(next, activatorEvent instanceof KeyboardEvent === false)
  }

  function onDragStart({ active, activatorEvent }: DragStartEvent) {
    const task = tasks.find(({ id }) => id === active.id)
    if (task) hold({ id: task.id, status: task.status, position: task.position }, activatorEvent)
  }

  function onDragMove({ active, collisions, activatorEvent }: DragMoveEvent) {
    const task = tasks.find(({ id }) => id === active.id)
    const status = STATUSES.find((value) => value === collisions?.[0]?.id)
    const card = active.rect.current.translated
    if (!task || !status || !card) return
    const position = positionAt(tasks, task, status, indexAt(status, task.id, card.top))
    if (status === place?.status && position === place.position) return
    hold({ id: task.id, status, position }, activatorEvent)
  }

  function onDragEnd({ active }: DragEndEvent) {
    const id = String(active.id)
    const task = tasks.find((task) => task.id === id)
    setPlace(undefined)
    if (!task || !place) return onCancel(id)
    if (task.status === place.status && task.position === place.position) return onCancel(id)
    onDrop(place)
  }

  return {
    activeTask: displayedTasks.find(({ id }) => id === place?.id),
    displayedTasks,
    dndProps: {
      sensors,
      collisionDetection: columnAt,
      onDragStart,
      onDragMove,
      onDragEnd,
      onDragCancel({ active }: DragEndEvent) {
        setPlace(undefined)
        onCancel(String(active.id))
      },
    },
  }
}

/** The column under the pointer, or the closest one beside it. */
const columnAt: CollisionDetection = ({ droppableContainers, droppableRects, pointerCoordinates, collisionRect }) => {
  const x = pointerCoordinates?.x ?? collisionRect.left + collisionRect.width / 2
  let closest = Infinity
  let column = droppableContainers[0]
  for (const container of droppableContainers) {
    const rect = droppableRects.get(container.id)
    if (!rect) continue
    const distance = Math.max(0, rect.left - x, x - rect.right)
    if (distance >= closest) continue
    closest = distance
    column = container
  }
  return [{ id: column.id }]
}

/** The place whose top is the closest to that of the held card. Where the held card is now doesn't matter. */
function indexAt(status: Status, heldId: string, top: number): number {
  const column = document.querySelector(`[data-status="${status}"] .column__cards`)
  if (!column) return 0
  let edge = column.getBoundingClientRect().top
  let index = 0
  for (const slot of column.querySelectorAll<HTMLElement>('.slot')) {
    if (slot.dataset.task === heldId) continue
    const step = slot.offsetHeight + gap
    if (top < edge + step / 2) break
    edge += step
    index++
  }
  return index
}

function positionAt(tasks: Task[], task: Task, status: Status, index: number): number {
  const column = tasks.filter((other) => other.status === status)
  if (column.indexOf(task) === index) return task.position
  const others = column.filter((other) => other !== task)
  const before = others[index - 1]?.position
  const after = others[index]?.position
  if (before !== undefined && after !== undefined) return (before + after) / 2
  if (before !== undefined) return before + 1000
  if (after !== undefined) return after - 1000
  return task.position
}

/** An arrow key takes the card past the next one in its column, or to the column beside. */
const nextPlace: KeyboardCoordinateGetter = (event, { active, currentCoordinates: { x, y }, context }) => {
  const slot = context.draggableNodes.get(active)?.node.current
  const column = slot?.closest<HTMLElement>('[data-status]')
  if (!slot || !column) return
  const { top } = slot.getBoundingClientRect()
  if (event.code === 'ArrowUp') return { x, y: top - stepOver(slot.previousElementSibling) }
  if (event.code === 'ArrowDown') return { x, y: top + stepOver(slot.nextElementSibling) }
  if (event.code === 'ArrowLeft') return { x: x + stepTo(column, column.previousElementSibling), y }
  if (event.code === 'ArrowRight') return { x: x + stepTo(column, column.nextElementSibling), y }
}

function stepOver(slot: Element | null): number {
  if (slot === null) return 0
  return slot.getBoundingClientRect().height + gap
}

function stepTo(from: HTMLElement, to: Element | null): number {
  if (to?.matches('[data-status]') !== true) return 0
  return to.getBoundingClientRect().left - from.getBoundingClientRect().left
}
