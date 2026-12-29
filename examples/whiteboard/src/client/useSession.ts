export { useSession }
export type { Session }

import { useEffect, useState } from 'react'
import { Abort, close } from 'telefunc/client'
import { onOpenBoard } from '../Whiteboard.telefunc'
import { recall, remember } from './memory'

type Session = Awaited<ReturnType<typeof onOpenBoard>>

const RETRY_MS = 3000
const UUID = /^[\da-f]{8}(-[\da-f]{4}){3}-[\da-f]{12}$/

/** Opens the board of this page's link, or a new one, and opens it again after a long time offline. */
function useSession(): { session: Session | null; error: string | null } {
  const [session, setSession] = useState<Session | null>(null)
  const [error, setError] = useState<string | null>(null)

  useEffect(() => {
    let current: Session | null = null
    let isGone = false
    void open()
    return () => {
      isGone = true
      if (current) void close(current)
    }

    async function open() {
      const next = await openBoard()
      if (isGone) return void close(next)
      showInAddressBar(next.boardId)
      current = next
      setSession(next)
      // Its next `sync` says that the connection is lost. The document stays, and the next call connects it again.
      next.doc.once('sync', () => void open())
    }

    async function openBoard(): Promise<Session> {
      while (true) {
        try {
          // Who comes back keeps the name that the others know
          const name = current?.me.meta.name ?? recall('name')
          const next = await onOpenBoard({ boardId: boardIdOfPage(), name })
          setError(null)
          return next
        } catch (err) {
          setError(messageOf(err))
          await new Promise((resolve) => setTimeout(resolve, RETRY_MS))
        }
      }
    }
  }, [])

  return { session, error }
}

/** The board of the link, else the one this visitor had open last. */
function boardIdOfPage(): string | undefined {
  const boardId = new URLSearchParams(location.search).get('board') ?? recall('board')
  if (boardId && UUID.test(boardId)) return boardId
}

function showInAddressBar(boardId: string): void {
  remember('board', boardId)
  const url = new URL(location.href)
  url.searchParams.set('board', boardId)
  history.replaceState(history.state, '', url)
}

function messageOf(err: unknown): string {
  if (err instanceof Abort && typeof err.abortValue === 'string') return err.abortValue
  return 'Can’t reach the board. Trying again.'
}
