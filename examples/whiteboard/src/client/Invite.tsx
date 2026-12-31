export { Invite }

import type { ExcalidrawImperativeAPI } from '@excalidraw/excalidraw/types'
import { useState, useSyncExternalStore, type FormEvent } from 'react'
import { LIMITS, NAME_PATTERN } from '../limits'
import { remember } from './memory'
import { RoomBar } from './RoomBar'
import type { Session } from './useSession'

type Props = { session: Session; editor: ExcalidrawImperativeAPI | null }

function Invite({ session: { room, me, boardId }, editor }: Props) {
  const { participants } = useSyncExternalStore(room.onChange, room.snapshot)
  const link = `${location.origin}${location.pathname}?board=${boardId}`
  const people = participants.map(({ id, meta, isConnected }) => {
    const person = { ...meta, id, away: isConnected === false }
    if (id === me.id) return { ...person, detail: 'You' }
    function follow() {
      if (!editor) return
      const { collaborators, userToFollow } = editor.getAppState()
      const socketId = [...collaborators.keys()].find((key) => key === id)
      if (!socketId) return
      let target = null
      if (userToFollow?.socketId !== id) target = { socketId, username: meta.name }
      editor.updateScene({ appState: { userToFollow: target } })
    }
    return { ...person, detail: 'Follow', follow }
  })
  return (
    <RoomBar title="Whiteboard" people={people} link={link} access="Anyone with the link can draw here.">
      <YourName me={me} />
    </RoomBar>
  )
}

function YourName({ me }: { me: Session['me'] }) {
  const [notice, setNotice] = useState('')
  async function save(event: FormEvent<HTMLFormElement>) {
    event.preventDefault()
    const name = String(new FormData(event.currentTarget).get('name')).trim()
    try {
      await me.updateMeta({ name })
      remember('name', name)
      setNotice('Name saved')
    } catch {
      setNotice('Couldn’t save your name.')
    }
  }

  return (
    <form onSubmit={save}>
      <label htmlFor="name">Your name</label>
      <div>
        <input
          id="name"
          name="name"
          defaultValue={me.meta.name}
          maxLength={LIMITS.name}
          required
          pattern={NAME_PATTERN}
          autoComplete="nickname"
          onChange={() => setNotice('')}
        />
        <button type="submit">Save</button>
      </div>
      <span role="status">{notice}</span>
    </form>
  )
}
