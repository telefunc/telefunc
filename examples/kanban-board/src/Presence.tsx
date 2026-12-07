export { useRoom, Avatars, RemoteCursors, cursorPublisher }
export type { Joined }

import { useEffect, useLayoutEffect, useRef, useState, useSyncExternalStore } from 'react'
import { close } from 'telefunc/client'
import { RoomError } from '@telefunc/room/client'
import { STATUSES, animalColors, type Cursor, type Status, type Task } from './board'
import { api } from './useBoard'
import { TaskCard } from './TaskCard'

type Joined = Awaited<ReturnType<typeof api.joinBoard>>

// user decision 2026-12-07: throttle cursor capture to 20 fps (50 ms) and animate remote cursors
const CURSOR_PUBLISH_INTERVAL_MS = 50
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

/** Publishes this tab's cursor at most every 50 ms, and its last position once it stops moving. */
function cursorPublisher(joined: Joined) {
  let latest: Cursor | undefined
  let lastSent = 0
  let timer: ReturnType<typeof setTimeout> | undefined
  const send = (lossy: boolean) => {
    clearTimeout(timer)
    timer = undefined
    if (!latest) return
    lastSent = performance.now()
    joined.me.publish(latest, { track: 'cursor', lossy }).catch((err) => {
      // A newer position replaced it, or the room is gone: nothing to do.
      if (!(err instanceof RoomError)) console.error(err)
    })
    latest = undefined
  }
  return {
    move(cursor: Cursor) {
      latest = cursor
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
      clearTimeout(timer)
    },
  }
}

type Remote = { cursor: Cursor; name: string; isNew: boolean }
type Box = { left: number; top: number; width: number; height: number }

/** The other participants' cursors, and the card each one drags, over the board's `columns`. */
function RemoteCursors({ joined, tasks, columns }: { joined: Joined; tasks: Task[]; columns: readonly Status[] }) {
  const [remotes, setRemotes] = useState<Map<string, Remote>>(new Map())
  const overlay = useRef<HTMLDivElement>(null)
  const [boxes, setBoxes] = useState<Partial<Record<Status, Box>>>({})

  // Where each shown column is on the board, measured again when the board resizes or shows other columns.
  const shownColumns = columns.join()
  useLayoutEffect(() => {
    const board = overlay.current!.parentElement!
    const observer = new ResizeObserver(() => {
      const next: Partial<Record<Status, Box>> = {}
      for (const column of board.querySelectorAll<HTMLElement>(':scope > [data-status]')) {
        const { offsetLeft: left, offsetTop: top, offsetWidth: width, offsetHeight: height } = column
        next[column.dataset.status as Status] = { left, top, width, height }
      }
      setBoxes(next)
    })
    observer.observe(board)
    return () => observer.disconnect()
  }, [shownColumns])

  useEffect(() => {
    const idleTimers = new Map<string, ReturnType<typeof setTimeout>>()
    const remove = (id: string) => {
      clearTimeout(idleTimers.get(id))
      idleTimers.delete(id)
      setRemotes((all) => {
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
        setRemotes((all) => {
          const next = new Map(all)
          next.set(from.id, { cursor, name: from.identity!, isNew: !all.has(from.id) })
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
      {[...remotes].map(([id, { cursor, name, isNew }]) => {
        const index = Math.min(STATUSES.length - 1, Math.floor(cursor.x * STATUSES.length))
        const box = boxes[STATUSES[index]!]
        // Its column isn't shown here.
        if (!box) return null
        const x = box.left + (cursor.x * STATUSES.length - index) * box.width
        const y = box.top + cursor.y * box.height
        const { color, ink } = animalColors(name)
        const dragged = cursor.draggingId && tasks.find((task) => task.id === cursor.draggingId)
        return (
          <div
            key={id}
            className="cursor"
            style={{
              transform: `translate3d(${x}px, ${y}px, 0)`,
              // Appears where it is, rather than gliding in from the corner.
              transition: isNew ? 'none' : undefined,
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
