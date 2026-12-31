export { useRoom, useEditingByTask, usePeople, RemoteCursors }
export type { Joined, RoomStatus }

import { useCallback, useEffect, useLayoutEffect, useRef, useState, useSyncExternalStore } from 'react'
import { close } from 'telefunc/client'
import '@telefunc/room/client'
import { STATUSES, guestColors, type Cursor, type Peer, type Status } from './board'
import { api } from './useBoard'
import type { Drag } from './utils/useFlipCards'

type Joined = Awaited<ReturnType<typeof api.joinBoard>>
type RoomStatus = 'connecting' | 'reconnecting' | 'connected' | 'error'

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
    if (prevMeta.name !== nextMeta.name || prevMeta.isConnected !== nextMeta.isConnected) {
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
        const { color, ink } = guestColors(name)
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

const JOIN_DELAYS_MS = [0, 500, 1000, 2000, 4000]

/** Joins the board's room for as long as the component is mounted, again when it was lost. */
function useRoom(boardId: string): { joined: Joined | undefined; status: RoomStatus; retry: () => void } {
  const [joined, setJoined] = useState<Joined>()
  const [status, setStatus] = useState<RoomStatus>('connecting')
  const [attempt, setAttempt] = useState(0)
  const retry = useCallback(() => setAttempt((count) => count + 1), [])

  useEffect(() => {
    let current: Joined | undefined
    let unmounted = false
    setJoined(undefined)
    void join()
    return () => {
      unmounted = true
      if (current) void leave(current)
    }
    async function join() {
      for (const delay of JOIN_DELAYS_MS) {
        if (delay > 0 || attempt > 0) setStatus('reconnecting')
        await new Promise((resolve) => setTimeout(resolve, delay))
        if (unmounted) return
        try {
          return enter(await api.joinBoard(boardId))
        } catch (err) {
          console.error(err)
        }
        if (unmounted) return
      }
      setStatus('error')
    }
    function enter(entered: Joined) {
      if (unmounted) return void leave(entered)
      current = entered
      current.me.onLeave(() => {
        if (unmounted === false) retry()
      })
      setJoined(current)
      setStatus('connected')
    }
  }, [boardId, attempt, retry])

  useEffect(() => {
    if (status === 'connected') return
    window.addEventListener('online', retry)
    return () => window.removeEventListener('online', retry)
  }, [status, retry])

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

function usePeople(joined?: Joined) {
  const subscribe = useCallback((update: () => void) => joined?.room.onChange(update) ?? (() => {}), [joined])
  const participants = useSyncExternalStore(subscribe, () => joined?.room.snapshot().participants) ?? []
  return participants.map(({ id, meta, isConnected }) => ({
    ...meta,
    id,
    away: isConnected === false,
    detail: (id === joined?.me.id && 'You') || undefined,
  }))
}

type RemoteMeta = { name: string; isConnected: boolean }
type Box = { left: number; top: number; width: number; first: Cursor }
type Motion = { draggingId?: string; grab?: Cursor; cursor: Cursor; x: number; y: number; initialized: boolean }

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
function RemoteCursors({
  joined,
  columns,
  showDrags,
}: {
  joined: Joined
  columns: readonly Status[]
  showDrags: (drags: Map<string, Drag>) => void
}) {
  const [remotes, setRemotes] = useState<Map<string, RemoteMeta>>(new Map())
  const overlay = useRef<HTMLDivElement>(null)
  const drops = useRef(new Map<string, Drag>())
  const motionsRef = useRef(new Map<string, Motion>())
  const elsRef = useRef(new Map<string, HTMLDivElement>())

  // Where each shown column is on the board, measured again when the board resizes or shows other columns.
  const shownColumns = columns.join()
  useLayoutEffect(() => {
    const board = overlay.current?.parentElement
    if (!board) throw new Error('Missing board element for remote cursors.')
    const reduced = matchMedia('(prefers-reduced-motion: reduce)')
    let boxes: Partial<Record<Status, Box>> = {}
    let frame: number | undefined
    let last = 0
    function schedule() {
      frame ??= requestAnimationFrame(tick)
    }
    const measure = () => {
      const next: Partial<Record<Status, Box>> = {}
      for (const column of board.querySelectorAll<HTMLElement>(':scope > [data-status]')) {
        const { offsetLeft: left, offsetTop: top, offsetWidth: width } = column
        const cards = column.querySelector<HTMLElement>('.column__cards')
        if (cards === null) continue
        const first = { x: cards.offsetLeft, y: cards.offsetTop }
        const status = STATUSES.find((value) => value === column.dataset.status)
        if (status) next[status] = { left, top, width, first }
      }
      boxes = next
      schedule()
    }
    function tick(now: number) {
      frame = undefined
      const dt = Math.min(32, Math.max(0, now - last))
      last = now
      const alpha = 1 - Math.exp(-dt / CURSOR_SMOOTHING_MS)
      const drags = new Map(drops.current)
      drops.current.clear()
      for (const [id, motion] of motionsRef.current) {
        const el = elsRef.current.get(id)
        if (!el) continue
        const target = project(motion.cursor, boxes)
        if (!target) {
          el.style.visibility = 'hidden'
          continue
        }
        el.style.visibility = 'visible'
        const distance = Math.hypot(target.x - motion.x, target.y - motion.y)
        if (reduced.matches || distance < 0.25 || motion.initialized === false) {
          motion.x = target.x
          motion.y = target.y
          motion.initialized = true
        } else {
          motion.x += (target.x - motion.x) * alpha
          motion.y += (target.y - motion.y) * alpha
          schedule()
        }
        el.style.transform = `translate3d(${motion.x}px, ${motion.y}px, 0)`
        const { draggingId, grab, x, y } = motion
        if (draggingId && grab && grab.x >= 0 && grab.x <= 1 && grab.y >= 0 && grab.y <= 1) {
          const status = STATUSES[Math.floor(motion.cursor.x * STATUSES.length)]
          drags.set(draggingId, { x, y, grab, status })
        }
      }
      showDrags(drags)
    }

    measure()
    const observer = new ResizeObserver(measure)
    observer.observe(board)
    const unsubscribe = joined.room.onPresence((entries) => {
      const active = new Map<string, RemoteMeta>()
      for (const { participant, state } of entries) {
        if (participant.id === joined.me.id || !state.cursor) continue
        const existing = motionsRef.current.get(participant.id)
        let draggingId
        if (participant.isConnected) draggingId = state.draggingId
        const drag = state.drag
        let grab
        if (drag && typeof drag === 'object') {
          if ('grab' in drag) grab = drag.grab
          else if (
            existing?.draggingId === drag.id &&
            STATUSES.includes(drag.status) &&
            Number.isFinite(drag.position)
          ) {
            const box = boxes[drag.status]
            if (box) drops.current.set(drag.id, { ...box.first, status: drag.status, position: drag.position })
          }
        }
        if (existing) {
          existing.draggingId = draggingId
          existing.grab = grab
          existing.cursor = state.cursor
        } else {
          const initial = project(state.cursor, boxes)
          motionsRef.current.set(participant.id, {
            cursor: state.cursor,
            draggingId,
            grab,
            x: initial?.x ?? 0,
            y: initial?.y ?? 0,
            initialized: initial !== null,
          })
        }
        active.set(participant.id, {
          name: participantName(participant.identity),
          isConnected: participant.isConnected,
        })
      }
      for (const id of motionsRef.current.keys()) {
        if (!active.has(id)) motionsRef.current.delete(id)
      }
      schedule()
      // Re-render only when peers appear, leave, or reconnect.
      setRemotes((prev) => (sameRemotes(prev, active) ? prev : active))
    })
    return () => {
      observer.disconnect()
      if (frame !== undefined) cancelAnimationFrame(frame)
      unsubscribe()
      motionsRef.current.clear()
      showDrags(new Map())
      setRemotes(new Map())
    }
  }, [joined, shownColumns, showDrags])

  return (
    <div ref={overlay} className="cursors" aria-hidden>
      {[...remotes].map(([id, { name, isConnected }]) => {
        const { color, ink } = guestColors(name)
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
          </div>
        )
      })}
    </div>
  )
}
