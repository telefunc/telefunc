export { LiveOrm }

import '../../channelTransport'
import React, { useEffect, useState } from 'react'
import { useMutation, useQueryClient, useSuspenseQuery, type QueryFunction } from '@tanstack/react-query'
import type { Live } from '@telefunc/live'
import { watch } from '@telefunc/live/tanstack-query'
import { withFallback } from 'vike-react-query'
import type { Orm } from './databases'
import {
  onGetTodos,
  onGetFirstTodos,
  onGetNotesOf,
  onOpenNotes,
  onGetTodosWithNotes,
  onAddTodo,
  onAddNote,
  onAddTodoAndNote,
  onAddTodoThenRollBack,
  onPrepareWriteOutsideRequest,
} from './LiveOrm.telefunc'

function LiveOrm({ orm }: { orm: Orm }) {
  const [hydrated, setHydrated] = useState(false)
  useEffect(() => setHydrated(true), [])

  return (
    <div>
      <h1>Live ORM: {orm}</h1>
      <p>Each list refetches when another tab or a server job writes rows it shows, and only then.</p>
      {hydrated && <span id="hydrated" />}
      <Writes orm={orm} />
      <div>
        <LiveList id="todos" queryKey={['live-orm-todos', orm]} queryFn={watch(onGetTodos, orm)} />
        <LiveList id="first-todos" queryKey={['live-orm-first-todos', orm]} queryFn={watch(onGetFirstTodos, orm)} />
        <LiveList
          id="todos-with-notes"
          queryKey={['live-orm-todos-with-notes', orm]}
          queryFn={watch(onGetTodosWithNotes, orm)}
        />
        <LiveList id="notes-of-1" queryKey={['live-orm-notes-of', orm, 1]} queryFn={watch(onGetNotesOf, orm, 1)} />
        <LiveList id="notes-of-2" queryKey={['live-orm-notes-of', orm, 2]} queryFn={watch(onGetNotesOf, orm, 2)} />
        {hydrated && <WatchedList id="watched-notes-of-1" orm={orm} getNotes={getNotes} />}
        {hydrated && <WatchedList id="returned-notes-of-1" orm={orm} getNotes={getReturnedNotes} />}
      </div>
    </div>
  )
}

const LiveList = withFallback(
  ({ id, queryKey, queryFn }: { id: string; queryKey: unknown[]; queryFn: QueryFunction<string[]> }) => {
    // Reading `dataUpdatedAt` re-renders on each fetch, also one returning the same rows. `staleTime: Infinity`: only
    // the server says when the rows are stale; the browser fetches a server-rendered list once, to watch it.
    const { data, dataUpdatedAt } = useSuspenseQuery({ queryKey, queryFn, staleTime: Infinity })
    // Completed fetches, the server's included: a test proves a write did not refetch this list.
    const fetches = useQueryClient().getQueryState(queryKey)?.dataUpdateCount
    return <List id={id} fetches={fetches} items={data} updatedAt={dataUpdatedAt} />
  },
)

const getNotes = (orm: Orm) => onGetNotesOf(orm, 1)
const getReturnedNotes = async (orm: Orm) => (await onOpenNotes(orm))(1)

/** The notes of the first todo, kept fresh by their `Live` alone: no data library. */
function WatchedList({ id, orm, getNotes }: { id: string; orm: Orm; getNotes: (orm: Orm) => Promise<Live<string[]>> }) {
  const [reconnects, setReconnects] = useState(0)
  const [state, setState] = useState({ items: [] as string[], fetches: 0 })
  useEffect(() => {
    const unmount = new AbortController()
    void show()
    return () => unmount.abort()

    async function show() {
      const notes = await getNotes(orm)
      if (unmount.signal.aborted) return void notes.close()
      unmount.signal.addEventListener('abort', () => void notes.close())
      const update = () => setState((s) => ({ items: notes.data, fetches: s.fetches + 1 }))
      notes.onReconnect(() => setReconnects((n) => n + 1))
      notes.onChange(update)
      update()
    }
  }, [orm, getNotes])
  return (
    <>
      <List id={id} fetches={state.fetches} items={state.items} />
      <span id={`${id}-reconnects`}>{reconnects}</span>
    </>
  )
}

function List({
  id,
  fetches,
  items,
  updatedAt,
}: { id: string; fetches: number | undefined; items: string[]; updatedAt?: number }) {
  return (
    <section data-updated-at={updatedAt}>
      <h2>{id}</h2>
      <p>
        Fetches: <span id={`${id}-fetches`}>{fetches}</span>
      </p>
      <ul id={`${id}-list`}>
        {items.map((text, i) => (
          <li key={i}>{text}</li>
        ))}
      </ul>
    </section>
  )
}

function Writes({ orm }: { orm: Orm }) {
  const [text, setText] = useState('')
  const writes = {
    'add-todo': useMutation({ mutationFn: () => onAddTodo(orm, text) }),
    'add-note-to-1': useMutation({ mutationFn: () => onAddNote(orm, 1, text) }),
    'add-note-to-2': useMutation({ mutationFn: () => onAddNote(orm, 2, text) }),
    'add-todo-and-note': useMutation({ mutationFn: () => onAddTodoAndNote(orm, text) }),
    'add-todo-then-roll-back': useMutation({ mutationFn: () => onAddTodoThenRollBack(orm, text) }),
    'prepare-write-outside-request': useMutation({ mutationFn: () => onPrepareWriteOutsideRequest(orm, text) }),
  }
  return (
    <div>
      <input id="text" type="text" value={text} onChange={(e) => setText(e.target.value)} />
      {Object.entries(writes).map(([id, write]) => (
        <button key={id} id={id} onClick={() => write.mutate()}>
          {id} {write.isSuccess && <span id={`${id}-done`}>✓</span>}
        </button>
      ))}
    </div>
  )
}
