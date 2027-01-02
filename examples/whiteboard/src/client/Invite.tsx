export { Invite }

import type { ExcalidrawImperativeAPI } from '@excalidraw/excalidraw/types'
import { useSyncExternalStore, type ReactNode } from 'react'
import { remember } from './memory'
import { RoomBar } from './RoomBar'
import type { Session } from './useSession'

type Props = { session: Session; editor: ExcalidrawImperativeAPI | null; connection: ReactNode }

function Invite({ session: { room, me, boardId }, editor, connection }: Props) {
  const { participants } = useSyncExternalStore(room.onChange, room.snapshot)
  const followedId = useSyncExternalStore(
    (update) => editor?.onUserFollow(update) ?? (() => {}),
    () => editor?.getAppState().userToFollow?.socketId,
  )
  const link = `${location.origin}${location.pathname}?board=${boardId}`
  async function rename(name: string) {
    try {
      await me.updateMeta({ name })
      remember('name', me.meta.name)
    } catch {}
  }

  const people = participants.map(({ id, meta, isConnected }) => {
    const person = { ...meta, id, away: isConnected === false }
    if (id === me.id) return { ...person, rename }
    function follow() {
      if (!editor) return
      const { collaborators, userToFollow } = editor.getAppState()
      const socketId = [...collaborators.keys()].find((key) => key === id)
      if (!socketId) return
      let target = null
      if (userToFollow?.socketId !== id) {
        document.documentElement.style.setProperty('--follow', meta.color)
        target = { socketId, username: meta.name }
      }
      editor.updateScene({ appState: { userToFollow: target } })
    }
    let detail = 'Follow'
    if (followedId === id) detail = 'Stop following'
    return { ...person, detail, follow }
  })
  return (
    <RoomBar
      title="Whiteboard"
      connection={connection}
      people={people}
      link={link}
      access="Anyone with the link can draw here."
    />
  )
}
