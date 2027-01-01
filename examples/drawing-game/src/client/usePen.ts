export { usePen }

import { type FocusEvent, type KeyboardEvent, type PointerEvent, useRef } from 'react'
import { CANVAS } from '../shared'
import type { GameClient } from './GameClient'
import type { Tool } from './tool'

type Point = { x: number; y: number }

/** Points closer than this don't change a line. */
const SPACING = 3
const KEY_STEPS: Record<string, Point> = {
  ArrowLeft: { x: -1, y: 0 },
  ArrowRight: { x: 1, y: 0 },
  ArrowUp: { x: 0, y: -1 },
  ArrowDown: { x: 0, y: 1 },
}

/** Draws with a mouse, a finger, a pen, or the arrow keys, where Space puts the pen down and lifts it. */
function usePen(client: GameClient, tool: Tool) {
  const line = useRef<{ id: number; end: Point } | null>(null)
  const at = useRef<Point>({ x: CANVAS.width / 2, y: CANVAS.height / 2 })

  function press(point: Point) {
    if (tool.type === 'bucket') return client.draw({ type: 'fill', color: tool.color, ...point })
    line.current = { id: Date.now(), end: point }
    add(point)
  }

  function move(point: Point) {
    if (!line.current) return
    const { end } = line.current
    if (Math.hypot(point.x - end.x, point.y - end.y) >= SPACING) add(point)
  }

  function add(point: Point) {
    if (!line.current) return
    line.current.end = point
    const { color, size } = tool
    client.draw({ type: 'line', id: line.current.id, color, size, points: [point.x, point.y] })
  }

  function lift() {
    line.current = null
  }

  return {
    onPointerDown(event: PointerEvent<HTMLCanvasElement>) {
      if (event.button !== 0 || !event.isPrimary) return
      event.currentTarget.setPointerCapture(event.pointerId)
      press(pointOf(event.currentTarget.getBoundingClientRect(), event))
    },
    onPointerMove(event: PointerEvent<HTMLCanvasElement>) {
      if (!event.isPrimary) return
      const bounds = event.currentTarget.getBoundingClientRect()
      at.current = pointOf(bounds, event)
      client.showKeyPen(null)
      client.movePen(at.current)
      if (line.current === null) return
      for (const step of event.nativeEvent.getCoalescedEvents()) move(pointOf(bounds, step))
      move(at.current)
    },
    onPointerUp: lift,
    onPointerCancel: lift,
    onPointerLeave: () => client.movePen(null),
    onFocus(event: FocusEvent<HTMLCanvasElement>) {
      if (event.currentTarget.matches(':focus-visible')) client.showKeyPen(at.current)
    },
    onKeyDown(event: KeyboardEvent<HTMLCanvasElement>) {
      if (event.key === 'z' && (event.ctrlKey || event.metaKey)) return client.undo()
      const step = KEY_STEPS[event.key]
      if (!step && event.key !== ' ') return
      event.preventDefault()
      if (step) {
        const length = 10 + Number(event.shiftKey) * 30
        at.current = inside({ x: at.current.x + step.x * length, y: at.current.y + step.y * length })
        client.movePen(at.current)
        move(at.current)
      } else if (line.current) lift()
      else press(at.current)
      client.showKeyPen(at.current)
    },
    onBlur() {
      client.showKeyPen(null)
      lift()
    },
  }
}

function pointOf(bounds: DOMRect, event: { clientX: number; clientY: number }): Point {
  const { clientX, clientY } = event
  const { left, top, width, height } = bounds
  return inside({
    x: Math.round(((clientX - left) / width) * CANVAS.width),
    y: Math.round(((clientY - top) / height) * CANVAS.height),
  })
}

function inside({ x, y }: Point): Point {
  return { x: Math.min(CANVAS.width, Math.max(0, x)), y: Math.min(CANVAS.height, Math.max(0, y)) }
}
