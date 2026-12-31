export { useSession, openAnotherRoom }
export type { Session }

import { nanoid } from 'nanoid'
import { useEffect, useState, useTransition } from 'react'
import { Abort, createClient } from 'telefunc/client'
import '@telefunc/room/client'
import '@telefunc/yjs/client'
import { forgetRoom, myRoom, rememberName, rememberRoom, savedName } from './visitor'
import type { Telefunctions } from './worker'

const api = createClient<Telefunctions>()
type Session = Awaited<ReturnType<typeof api.openRoom>>

/** Tells the server that it's this page again, which then takes its own place in the room. */
const visitorKey = nanoid()
const requested = new URLSearchParams(location.search).get('room')
const invalid = requested !== null && /^[\w-]{21}$/.test(requested) === false
const firstSession = invalid === false && openSession()

/** The room this page is in. `reopen()` joins it again, once the connection was lost for long. */
function useSession() {
  const [session, setSession] = useState<Session>()
  const [refusal, setRefusal] = useState<string>()
  const [isOpening, startOpening] = useTransition()

  function show(opening: Promise<Session>) {
    startOpening(async () => {
      try {
        setSession(await opening)
        setRefusal(undefined)
      } catch (error) {
        setRefusal(reasonOf(error))
      }
    })
  }
  useEffect(() => {
    if (firstSession) show(firstSession)
  }, [])

  return { session, refusal, isOpening, invalid, reopen: () => show(openSession()) }
}

/** Joins the room. After a lost connection, the documents are the same ones again. */
async function openSession(): Promise<Session> {
  const session = await api.openRoom({ roomId: myRoom(), visitorKey, name: savedName() })
  rememberRoom(session.room.id)
  rememberName(session.me.meta.name)
  return session
}

function openAnotherRoom(): void {
  forgetRoom()
  location.assign('/')
}

function reasonOf(error: unknown): string {
  if (error instanceof Abort) return String(error.abortValue)
  return "The room can't be reached."
}
