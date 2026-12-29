export { YjsDemo }

import React, { useEffect, useRef, useState } from 'react'
import type { Awareness } from 'y-protocols/awareness'
import * as Y from 'yjs'
import { Abort, close } from 'telefunc/client'
import {
  onOpenDoc,
  onWatchDoc,
  onOpenReadOnly,
  onOpenChecked,
  onOpenStored,
  onIsStored,
  onDeleteStored,
} from './Yjs.telefunc'
import { sleep } from '../../sleep'

/** Over the `config.maxPayloadSize` of every lane */
const tooLarge = 'x'.repeat(5 * 2 ** 20)

type OpenedSession = Awaited<ReturnType<typeof openDoc>>

async function openDoc(guid: string, userName: string) {
  const session = await onOpenDoc(guid, userName)
  const awareness = session.doc.awareness(session.me)
  // Adds to what the telefunction returned, which is what `close()` takes
  return Object.assign(session, { awareness })
}

function peerNames(awareness: Awareness): string[] {
  const names: string[] = []
  for (const state of awareness.getStates().values()) {
    const { user, caret } = state as { user?: { name?: string }; caret?: number }
    if (user?.name && caret !== undefined) names.push(`${user.name} at ${caret}`)
    else if (user?.name) names.push(user.name)
  }
  return names.sort()
}

async function waitFor(predicate: () => boolean | Promise<boolean>, timeoutMs = 10_000): Promise<void> {
  const start = Date.now()
  while (!(await predicate())) {
    if (Date.now() - start > timeoutMs) throw new Error('Timed out waiting for Yjs state')
    await sleep(25)
  }
}

function YjsDemo() {
  const [result, setResult] = useState('')
  const [hydrated, setHydrated] = useState(false)
  const sessionRef = useRef<OpenedSession | null>(null)
  const ignoredRef = useRef<unknown>(null)
  const eventsRef = useRef<unknown[]>([])
  useEffect(() => setHydrated(true), [])

  function publishTabState(session: OpenedSession, state: { isSame?: boolean } = {}) {
    setResult(
      JSON.stringify({
        peers: peerNames(session.awareness),
        text: session.doc.getText('content').toString(),
        isConnected: session.doc.isConnected,
        isClosed: session.doc.isClosed,
        events: eventsRef.current,
        keepsAwareness: session.doc.awareness(session.me) === session.awareness,
        ...state,
      }),
    )
  }

  async function runJoin() {
    setResult('')
    const params = new URLSearchParams(location.search)
    const guid = params.get('guid') ?? `yjs-collab-${crypto.randomUUID()}`
    const user = params.get('user') ?? 'Alice'
    const previous = sessionRef.current
    // The page left an earlier one without closing it
    if (!previous) ignoredRef.current = await onOpenDoc(guid, user)
    const session = await openDoc(guid, user)
    const isSame = session.doc === previous?.doc
    sessionRef.current = session
    const sync = () => {
      if (sessionRef.current === session) publishTabState(session, { isSame })
    }
    session.doc.onChange(sync)
    session.awareness.on('change', sync)
    if (!isSame) {
      session.doc.onDisconnect(() => eventsRef.current.push('disconnected'))
      session.doc.onClose((err) => eventsRef.current.push(err?.name))
    }
    sync()
  }

  async function runWrite() {
    const session = sessionRef.current
    if (!session) return
    const textToAdd = new URLSearchParams(location.search).get('write') ?? 'hello'
    const text = session.doc.getText('content')
    if (textToAdd === 'hello') {
      const { length } = text
      text.insert(0, tooLarge)
      await waitFor(() => text.length === length)
    }
    text.insert(text.length, textToAdd)
    session.awareness.setLocalStateField('caret', text.length)
  }

  async function runLeave() {
    const session = sessionRef.current
    if (!session) return
    sessionRef.current = null
    await close(session)
    publishTabState(session)
  }

  async function runReadOnly() {
    setResult('')
    const session = await onOpenReadOnly(`yjs-readonly-${crypto.randomUUID()}`)
    try {
      const text = session.doc.getText('content')
      const initialText = text.toString()
      text.insert(0, 'blocked-')
      let heardText = ''
      session.doc.onChange(() => (heardText = text.toString()))
      await session.pushFromServer()
      await waitFor(() => heardText.includes('server'))
      const serverText = await session.readServerText()
      setResult(JSON.stringify({ initialText, serverText, pageText: text.toString(), done: true }))
    } finally {
      await close(session)
    }
  }

  /** Loses the right to edit in one doc and gets it back, and loses the right to read in another. */
  async function runRevoke() {
    setResult('')
    const editor = await onOpenChecked(`yjs-revoke-edit-${crypto.randomUUID()}`)
    const reader = await onOpenChecked(`yjs-revoke-read-${crypto.randomUUID()}`)
    try {
      const text = editor.doc.getText('content')
      const errors: unknown[] = []
      editor.doc.onError((error) => errors.push(error))
      text.insert(0, 'allowed')
      await waitFor(async () => (await editor.readServerText()) === 'allowed')
      await editor.setRights({ edit: false })
      text.insert(7, ' refused')
      await waitFor(() => errors.length > 0)
      const textAfterRefusal = text.toString()
      await editor.setRights({ edit: true })
      text.insert(7, ' again')
      await waitFor(async () => (await editor.readServerText()) !== 'allowed')
      const serverText = await editor.readServerText()

      let abortValue: unknown
      reader.doc.onClose((err) => {
        if (err instanceof Abort) abortValue = err.abortValue
      })
      await reader.setRights({ read: false })
      await reader.pushFromServer()
      await waitFor(() => reader.doc.isClosed)
      const readerText = reader.doc.getText('content').toString()
      const { length } = errors
      setResult(JSON.stringify({ textAfterRefusal, errors: length, serverText, readerText, abortValue, done: true }))
    } finally {
      await close(editor)
      await close(reader)
    }
  }

  /** Watches Alice without joining, then joins as Bob and leaves again. Then Alice joins once more, as a page does
   *  that lost its server. */
  async function runWatch() {
    setResult('')
    const guid = `yjs-watch-${crypto.randomUUID()}`
    const alice = await openDoc(guid, 'Alice')
    const watcher = await onWatchDoc(guid)
    const { room, doc } = watcher
    try {
      const watching = doc.awareness()
      await waitFor(() => peerNames(watching).includes('Alice'))
      const countWatched = room.count
      const bob = await room.join({ meta: { name: 'Bob' } })
      doc.awareness(bob).setLocalStateField('caret', 7)
      await waitFor(() => peerNames(alice.awareness).includes('Bob at 7'))
      await bob.updateMeta({ name: 'Rob' })
      await waitFor(() => peerNames(alice.awareness).includes('Rob at 7'))
      const stillWatching = peerNames(watching)
      await bob.leave()
      await waitFor(() => peerNames(alice.awareness).length === 0)
      const aliceAgain = await room.join({ meta: { name: 'Alice' } })
      alice.doc.awareness(aliceAgain).setLocalStateField('caret', 3)
      await waitFor(() => peerNames(watching).includes('Alice at 3'))
      setResult(JSON.stringify({ countWatched, stillWatching, done: true }))
    } finally {
      await close(alice)
      await close(watcher)
    }
  }

  async function runStored() {
    setResult('')
    const id = `yjs-stored-${crypto.randomUUID()}`
    const written = await onOpenStored(id)
    written.getText('content').insert(0, 'Milk')
    await close(written)
    await waitFor(() => onIsStored(id))

    const reopened = await onOpenStored(id)
    const reopenedText = reopened.getText('content').toString()
    const closes: unknown[] = []
    reopened.onClose((err) => closes.push(err))
    await onDeleteStored(id)
    await waitFor(() => reopened.isClosed)
    setResult(JSON.stringify({ reopenedText, closes, isStored: await onIsStored(id), done: true }))
  }

  async function runFlushClose() {
    setResult('')
    const guid = `yjs-flush-${crypto.randomUUID()}`
    const a = await openDoc(guid, 'Writer')
    const b = await openDoc(guid, 'Reader')
    try {
      await waitFor(() => peerNames(b.awareness).includes('Writer'))
      const mapA = a.doc.getMap<string>('items')
      const undoManager = new Y.UndoManager(a.doc)
      mapA.set('k1', 'v1')
      undoManager.stopCapturing()
      mapA.delete('k1')
      undoManager.undo()
      mapA.set('k2', 'v2')
      mapA.set('k3', 'v3')
      await close(a)

      const mapB = b.doc.getMap<string>('items')
      await waitFor(() => mapB.get('k2') === 'v2' && mapB.get('k3') === 'v3')
      setResult(JSON.stringify({ entries: Object.fromEntries(mapB.entries()), done: true }))
    } finally {
      await close(a)
      await close(b)
    }
  }

  return (
    <div className="max-w-3xl mx-auto px-8 py-10 space-y-4">
      <h1 className="text-2xl font-bold">Yjs Playground</h1>
      {hydrated && <span id="hydrated" />}

      <button id="test-yjs-join" onClick={() => void runJoin()}>
        Join doc
      </button>

      <button id="test-yjs-write" onClick={runWrite}>
        Write text
      </button>

      <button id="test-yjs-leave" onClick={() => void runLeave()}>
        Leave doc
      </button>

      <button id="test-yjs-readonly" onClick={() => void runReadOnly()}>
        Read-only doc
      </button>

      <button id="test-yjs-revoke" onClick={() => void runRevoke()}>
        Revoke access
      </button>

      <button id="test-yjs-watch" onClick={() => void runWatch()}>
        Watch carets
      </button>

      <button id="test-yjs-stored" onClick={() => void runStored()}>
        Stored doc
      </button>

      <button id="test-yjs-flush-close" onClick={() => void runFlushClose()}>
        Flush on close
      </button>

      <pre id="yjs-result">{result}</pre>
    </div>
  )
}
