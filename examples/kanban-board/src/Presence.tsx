export { useRoom, useEditingByTask, Avatars, RemoteCursors }
export type { Joined, RoomStatus }

import { useCallback, useEffect, useLayoutEffect, useRef, useState, useSyncExternalStore } from 'react'
import { close } from 'telefunc/client'
import '@telefunc/room/client'
import { STATUSES, animalColors, initials, type Cursor, type Peer, type Status, type Task } from './board'
import { api } from './useBoard'
import { TaskCard } from './TaskCard'

type Joined = Awaited<ReturnType<typeof api.joinBoard>>
type RoomStatus = 'connecting' | 'connected' | 'error'

function sameEditingByTask(prev: Map<string, Peer[]>, next: Map<string, Peer[]>): boolean {
  if (prev.size !== next.size) return false
  for (const [taskId, list] of next) {
    const old = prev.get(taskId)
    if (!old || old.length !== list.length) return false
    for (let i = 0; i < list.length; i++) {
      if (old[i].id !== list[i].id) return false
    }
  }
  return true
}

function sameRemotes(prev: Map<string, RemoteMeta>, next: Map<string, RemoteMeta>): boolean {
  if (prev.size !== next.size) return false
  for (const [id, nextMeta] of next) {
    const prevMeta = prev.get(id)
    if (!prevMeta) return false
    if (
      prevMeta.name !== nextMeta.name ||
      prevMeta.draggingId !== nextMeta.draggingId ||
      prevMeta.isConnected !== nextMeta.isConnected
    ) {
      return false
    }
  }
  return true
}

/** Tracks which other connected participants are currently editing each task card. */
function useEditingByTask(joined: Joined | undefined): ReadonlyMap<string, Peer[]> {
  const [byTask, setByTask] = useState<Map<string, Peer[]>>(() => new Map())
  useEffect(() => {
    if (!joined) {
      setByTask(new Map())
      return
    }
    return joined.room.onPresence((entries) => {
      const next = new Map<string, Peer[]>()
      for (const { participant, state } of entries) {
        if (participant.id === joined.me.id || !participant.isConnected) continue
        const taskId = state.editing?.taskId
        if (!taskId) continue
        const name = participantName(participant.identity)
        const { color, ink } = animalColors(name)
        const list = next.get(taskId)
        const peer = { id: participant.id, name, color, ink }
        if (list) list.push(peer)
        else next.set(taskId, [peer])
      }
      setByTask((prev) => (sameEditingByTask(prev, next) ? prev : next))
    })
  }, [joined])
  return byTask
}

/** Exponential smoothing time constant (ms) for remote cursor rAF interpolation (absorbs cross-region network jitter). */
const CURSOR_SMOOTHING_MS = 65

/** Joins the board's room for as long as the component is mounted. */
function useRoom(boardId: string): { joined: Joined | undefined; status: RoomStatus; retry: () => void } {
  const [joined, setJoined] = useState<Joined>()
  const [status, setStatus] = useState<RoomStatus>('connecting')
  const [attempt, setAttempt] = useState(0)
  const retry = useCallback(() => setAttempt((count) => count + 1), [])

  useEffect(() => {
    let current: Joined | undefined
    let unmounted = false
    setJoined(undefined)
    setStatus('connecting')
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
        if (!unmounted) setStatus('error')
        return
      }
      if (unmounted) {
        void leave(current)
        return
      }
      setJoined(current)
      setStatus('connected')
    }
  }, [boardId, attempt])

  return { joined, status, retry }
}

async function leave(joined: Joined) {
  try {
    await joined.me.leave()
  } catch {
    // Closing the handle below cleans up the connection even if leave failed.
  }
  await close(joined)
}

function Avatars({ joined }: { joined: Joined }) {
  const { participants } = useSyncExternalStore(joined.room.onChange, joined.room.snapshot)
  const shown = participants.slice(0, 6)
  return (
    <div className="avatars" aria-label={`${participants.length} online`}>
      {shown.map(({ id, identity, isConnected }) => {
        const name = participantName(identity)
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

type RemoteMeta = { name: string; draggingId: string | undefined; isConnected: boolean }
type Box = { left: number; top: number; width: number }
type Motion = { cursor: Cursor; x: number; y: number; initialized: boolean }

function participantName(identity: string | null): string {
  if (!identity) throw new Error('Expected room participant to have an assigned identity.')
  return identity
}

function project(cursor: Cursor, boxes: Partial<Record<Status, Box>>): { x: number; y: number } | null {
  const index = Math.min(STATUSES.length - 1, Math.floor(cursor.x * STATUSES.length))
  const box = boxes[STATUSES[index]]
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
    const board = overlay.current?.parentElement
    if (!board) throw new Error('Missing board element for remote cursors.')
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
    const unsubscribe = joined.room.onPresence((entries) => {
      const active = new Map<string, RemoteMeta>()
      for (const { participant, state } of entries) {
        if (participant.id === joined.me.id || !state.cursor) continue
        const existing = motionsRef.current.get(participant.id)
        if (existing) {
          existing.cursor = state.cursor
        } else {
          const initial = project(state.cursor, boxesRef.current)
          motionsRef.current.set(participant.id, {
            cursor: state.cursor,
            x: initial?.x ?? 0,
            y: initial?.y ?? 0,
            initialized: initial !== null,
          })
        }
        active.set(participant.id, {
          name: participantName(participant.identity),
          draggingId: state.draggingId,
          isConnected: participant.isConnected,
        })
      }
      for (const id of motionsRef.current.keys()) {
        if (!active.has(id)) motionsRef.current.delete(id)
      }
      // Re-render only when peers appear, leave, reconnect, or change dragged card.
      setRemotes((prev) => (sameRemotes(prev, active) ? prev : active))
    })
    return () => {
      unsubscribe()
      motionsRef.current.clear()
      setRemotes(new Map())
    }
  }, [joined])

  return (
    <div ref={overlay} className="cursors" aria-hidden>
      {[...remotes].map(([id, { name, draggingId, isConnected }]) => {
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
            className={isConnected ? 'cursor' : 'cursor cursor--offline'}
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
