export { useSession, startNewBoard }
export type { Session }

import { useEffect, useState, useTransition } from 'react'
import { Abort } from 'telefunc/client'
import { onOpenBoard } from '../Whiteboard.telefunc'
import { recall, remember } from './memory'

type Session = Awaited<ReturnType<typeof onOpenBoard>>

const UUID = /^[\da-f]{8}-[\da-f]{4}-[1-8][\da-f]{3}-[89ab][\da-f]{3}-[\da-f]{12}$/

const requested = new URLSearchParams(location.search).get('board')
const invalid = requested !== null && UUID.test(requested) === false
const firstSession = invalid === false && openBoard()

function startNewBoard() {
  remember('board', '')
  const url = new URL(location.href)
  url.searchParams.delete('board')
  location.assign(url)
}

/** The board this page has open. `reopen()` opens it again, once the connection was lost for long. */
function useSession() {
  const [session, setSession] = useState<Session>()
  const [problem, setProblem] = useState<string>()
  const [isOpening, startOpening] = useTransition()

  function show(opening: Promise<Session>) {
    startOpening(async () => {
      try {
        setSession(await opening)
        setProblem(undefined)
      } catch (err) {
        setProblem(messageOf(err))
      }
    })
  }
  useEffect(() => {
    if (firstSession) show(firstSession)
  }, [])

  // Who comes back keeps the name that the others know
  const reopen = () => show(openBoard(session?.me.meta.name))
  return { session, problem, isOpening, reopen, invalid }
}

/** Opens the board of this page's link, or a new one. */
async function openBoard(name = recall('name')): Promise<Session> {
  const session = await onOpenBoard({ boardId: boardIdOfPage(), name })
  showInAddressBar(session.boardId)
  return session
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
  return 'Can’t reach the board.'
}
