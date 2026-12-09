export { useRoom, Avatars, RemoteCursors, cursorPublisher }
export type { Joined }

import { useEffect, useLayoutEffect, useRef, useState, useSyncExternalStore } from 'react'
import { close } from 'telefunc/client'
import { RoomError } from '@telefunc/room/client'
import { STATUSES, animalColors, type Cursor, type Status, type Task } from './board'
import { api } from './useBoard'
import { TaskCard } from './TaskCard'

type Joined = Awaited<ReturnType<typeof api.joinBoard>>

// user decision 2026-12-07: throttle cursor capture (25 fps) and animate remote cursors smoothly via rAF lerp
const CURSOR_PUBLISH_INTERVAL_MS = 40
/** Exponential smoothing time constant (ms) for remote cursor rAF interpolation. */
const CURSOR_SMOOTHING_MS = 35
/** A cursor that hasn't moved for this long is hidden. */
const CURSOR_IDLE_MS = 5000

/** Joins the board's room for as long as the component is mounted. */
function useRoom(boardId: string): Joined | undefined {
  const [joined, setJoined] = useState<Joined>()
  useEffect(() => {
    let current: Joined | undefined
    let unmounted = false
    void join()
    return () => {
      unmounted = true
      if (current) void leave(current)
    }
    async function join() {
      try {
        current = await api.joinBoard(boardId)
      } catch (err) {
        console.error(err)
        return
      }
      if (unmounted) void leave(current)
      else setJoined(current)
    }
  }, [boardId])
  return joined
}

async function leave(joined: Joined) {
  await joined.me.leave().catch(() => {})
  await close(joined)
}

function Avatars({ joined }: { joined: Joined }) {
  const { participants } = useSyncExternalStore(joined.room.onChange, joined.room.snapshot)
  const shown = participants.slice(0, 6)
  return (
    <div className="avatars" aria-label={`${participants.length} online`}>
      {shown.map(({ id, identity, isConnected }) => {
        const name = identity!
        const { color, ink } = animalColors(name)
        return (
          <span
            key={id}
            className={isConnected ? 'avatar' : 'avatar avatar--offline'}
            style={{ background: color, color: ink }}
            title={id === joined.me.id ? `${name} (you)` : isConnected ? name : `${name} (offline)`}
          >
            {initials(name)}
          </span>
        )
      })}
      {participants.length > shown.length && (
        <span className="avatar avatar--more">+{participants.length - shown.length}</span>
      )}
    </div>
  )
}

function initials(name: string) {
  return name
    .split(' ')
    .map((word) => word[0])
    .join('')
}

/** Publishes this tab's cursor at up to 25 fps, letting Telefunc's `lossy: true` transport pace and coalesce under backpressure. */
function cursorPublisher(joined: Joined) {
  let latest: Cursor | undefined
  let lastSent = 0
  let stopped = false
  let timer: ReturnType<typeof setTimeout> | undefined
  const send = (lossy: boolean) => {
    clearTimeout(timer)
    timer = undefined
    if (stopped || !latest) return
    const payload = latest
    latest = undefined
    lastSent = performance.now()
    void joined.me.publish(payload, { track: 'cursor', lossy }).catch((err) => {
      // A newer position replaced it, or the room is gone: nothing to do.
      if (!(err instanceof RoomError)) console.error(err)
    })
  }
  return {
    move(cursor: Cursor) {
      latest = cursor
      if (stopped) return
      const wait = lastSent + CURSOR_PUBLISH_INTERVAL_MS - performance.now()
      if (wait <= 0) send(true)
      else timer ??= setTimeout(() => send(true), wait)
    },
    /** Sends `cursor` now, not lossy: the start and the end of a drag. */
    flush(cursor: Cursor) {
      latest = cursor
      send(false)
    },
    stop() {
      stopped = true
      clearTimeout(timer)
    },
  }
}

type RemoteMeta = { name: string; draggingId: string | null }
type Box = { left: number; top: number; width: number }
type Motion = { cursor: Cursor; x: number; y: number; initialized: boolean }

function project(cursor: Cursor, boxes: Partial<Record<Status, Box>>): { x: number; y: number } | null {
  const index = Math.min(STATUSES.length - 1, Math.floor(cursor.x * STATUSES.length))
  const box = boxes[STATUSES[index]!]
  if (!box) return null
  return {
    x: box.left + (cursor.x * STATUSES.length - index) * box.width,
    y: box.top + cursor.y,
  }
}

/** The other participants' cursors, and the card each one drags, smoothed at display refresh rate via rAF. */
function RemoteCursors({ joined, tasks, columns }: { joined: Joined; tasks: Task[]; columns: readonly Status[] }) {
  const [remotes, setRemotes] = useState<Map<string, RemoteMeta>>(new Map())
  const overlay = useRef<HTMLDivElement>(null)
  const boxesRef = useRef<Partial<Record<Status, Box>>>({})
  const motionsRef = useRef(new Map<string, Motion>())
  const elsRef = useRef(new Map<string, HTMLDivElement>())

  // Where each shown column is on the board, measured again when the board resizes or shows other columns.
  const shownColumns = columns.join()
  useLayoutEffect(() => {
    const board = overlay.current!.parentElement!
    const measure = () => {
      const next: Partial<Record<Status, Box>> = {}
      for (const column of board.querySelectorAll<HTMLElement>(':scope > [data-status]')) {
        const { offsetLeft: left, offsetTop: top, offsetWidth: width } = column
        next[column.dataset.status as Status] = { left, top, width }
      }
      boxesRef.current = next
    }
    measure()
    const observer = new ResizeObserver(measure)
    observer.observe(board)
    return () => observer.disconnect()
  }, [shownColumns])

  // Continuous 60/120 Hz exponential interpolation directly on DOM transform (zero React re-renders per frame).
  useEffect(() => {
    let raf = 0
    let last = performance.now()
    const tick = (now: number) => {
      const dt = Math.min(64, Math.max(0, now - last))
      last = now
      const alpha = 1 - Math.exp(-dt / CURSOR_SMOOTHING_MS)
      const boxes = boxesRef.current
      for (const [id, motion] of motionsRef.current) {
        const el = elsRef.current.get(id)
        if (!el) continue
        const target = project(motion.cursor, boxes)
        if (!target) {
          el.style.visibility = 'hidden'
          continue
        }
        el.style.visibility = 'visible'
        if (!motion.initialized) {
          motion.x = target.x
          motion.y = target.y
          motion.initialized = true
        } else {
          motion.x += (target.x - motion.x) * alpha
          motion.y += (target.y - motion.y) * alpha
        }
        el.style.transform = `translate3d(${motion.x}px, ${motion.y}px, 0)`
      }
      raf = requestAnimationFrame(tick)
    }
    raf = requestAnimationFrame(tick)
    return () => cancelAnimationFrame(raf)
  }, [])

  useEffect(() => {
    const idleTimers = new Map<string, ReturnType<typeof setTimeout>>()
    const remove = (id: string) => {
      clearTimeout(idleTimers.get(id))
      idleTimers.delete(id)
      motionsRef.current.delete(id)
      setRemotes((all) => {
        if (!all.has(id)) return all
        const next = new Map(all)
        next.delete(id)
        return next
      })
    }
    const unsubscribe = joined.room.subscribe(
      (cursor, { from }) => {
        if (from.id === joined.me.id) return
        clearTimeout(idleTimers.get(from.id))
        idleTimers.set(
          from.id,
          setTimeout(() => remove(from.id), CURSOR_IDLE_MS),
        )
        const existing = motionsRef.current.get(from.id)
        if (existing) {
          existing.cursor = cursor
        } else {
          const initial = project(cursor, boxesRef.current)
          motionsRef.current.set(from.id, {
            cursor,
            x: initial?.x ?? 0,
            y: initial?.y ?? 0,
            initialized: initial !== null,
          })
        }
        // Only trigger a React render when the peer appears or starts/stops dragging a card.
        setRemotes((all) => {
          const prev = all.get(from.id)
          if (prev && prev.name === from.identity && prev.draggingId === cursor.draggingId) return all
          const next = new Map(all)
          next.set(from.id, { name: from.identity!, draggingId: cursor.draggingId })
          return next
        })
      },
      { track: 'cursor' },
    )
    const stopLeave = joined.room.onLeave((member) => remove(member.id))
    return () => {
      unsubscribe()
      stopLeave()
      for (const timer of idleTimers.values()) clearTimeout(timer)
    }
  }, [joined])

  return (
    <div ref={overlay} className="cursors" aria-hidden>
      {[...remotes].map(([id, { name, draggingId }]) => {
        const { color, ink } = animalColors(name)
        const dragged = draggingId && tasks.find((task) => task.id === draggingId)
        const motion = motionsRef.current.get(id)
        return (
          <div
            key={id}
            ref={(el) => {
              if (el) elsRef.current.set(id, el)
              else elsRef.current.delete(id)
            }}
            className="cursor"
            style={{
              visibility: motion?.initialized ? 'visible' : 'hidden',
              transform: motion?.initialized ? `translate3d(${motion.x}px, ${motion.y}px, 0)` : undefined,
            }}
          >
            <svg width="16" height="16" viewBox="0 0 16 16" aria-hidden>
              <path d="M1 1l5.5 14 2-6 6-2z" fill={color} stroke="white" strokeWidth="1.2" strokeLinejoin="round" />
            </svg>
            <span className="cursor__name" style={{ background: color, color: ink }}>
              {name}
            </span>
            {dragged && (
              <div className="cursor__ghost" style={{ borderColor: color }}>
                <TaskCard task={dragged} compact />
              </div>
            )}
          </div>
        )
      })}
    </div>
  )
}
