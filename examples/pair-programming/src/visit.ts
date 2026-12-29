export { useVisit, openAnotherRoom }

import { useSyncExternalStore } from 'react'
import { Abort, close } from 'telefunc/client'
import { LIMITS } from './limits'
import { openSession, type Session } from './session'
import { forgetRoom } from './visitor'

type Visit = {
  session?: Session
  /** Why the server doesn't let this page into the room. */
  refusal?: string
  /** The page left the room for as long as nobody uses it, which costs nothing then. */
  isAway: boolean
}

const RETRY_MS = 2000
const SIGNS_OF_LIFE = ['pointerdown', 'pointermove', 'keydown', 'focus', 'visibilitychange']

let visit: Visit = { isAway: false }
let joined: Session | undefined
let pause: ReturnType<typeof setTimeout>
const listeners = new Set<() => void>()

void join()
for (const type of SIGNS_OF_LIFE) addEventListener(type, stay, { passive: true, capture: true })

function useVisit(): Visit {
  return useSyncExternalStore(subscribe, () => visit)
}

/** Joins the room, and does so again after a connection that was lost for long. */
async function join(): Promise<void> {
  try {
    const session = await openSession()
    joined = session
    session.me.onLeave((cause) => {
      if (cause.type === 'removed') refuse(session, String(cause.reason))
      else joinAgain(session)
    })
    // Its next `sync` says that the connection is lost
    session.doc.once('sync', () => joinAgain(session))
    session.doc.on('update', stayIfSeen)
    session.progress.on('update', stayIfSeen)
    show({ session, isAway: false })
    stay()
  } catch (error) {
    if (error instanceof Abort) show({ refusal: String(error.abortValue), isAway: false })
    else setTimeout(join, RETRY_MS)
  }
}

function joinAgain(session: Session): void {
  if (session !== joined) return
  joined = undefined
  void join()
}

function refuse(session: Session, refusal: string): void {
  if (session !== joined) return
  joined = undefined
  show({ refusal, isAway: false })
  void close(session)
}

/** Someone uses this page: it stays in the room, or comes back. */
function stay(): void {
  const isHidden = document.visibilityState === 'hidden'
  let minutes = LIMITS.idleMinutes
  if (isHidden) minutes = LIMITS.hiddenMinutes
  clearTimeout(pause)
  pause = setTimeout(leaveForNow, minutes * 60_000)
  if (isHidden || !visit.isAway) return
  show({ ...visit, isAway: false })
  void join()
}

function stayIfSeen(): void {
  if (document.visibilityState === 'visible') stay()
}

function leaveForNow(): void {
  if (!joined) return
  const session = joined
  joined = undefined
  session.doc.off('update', stayIfSeen)
  session.progress.off('update', stayIfSeen)
  show({ session, isAway: true })
  void close(session)
}

function openAnotherRoom(): void {
  forgetRoom()
  location.assign('/')
}

function show(next: Visit): void {
  visit = next
  for (const listener of listeners) listener()
}

function subscribe(listener: () => void): () => void {
  listeners.add(listener)
  return () => listeners.delete(listener)
}
