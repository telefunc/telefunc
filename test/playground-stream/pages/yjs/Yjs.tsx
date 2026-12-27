export { YjsDemo }

import React, { useEffect, useRef, useState } from 'react'
import type { Awareness } from 'y-protocols/awareness'
import * as Y from 'yjs'
import { close } from 'telefunc/client'
import '@telefunc/yjs/awareness'
import { onOpenDoc, onOpenReadOnly, onOpenChecked } from './Yjs.telefunc'

type OpenedSession = Awaited<ReturnType<typeof openDoc>>

async function openDoc(guid: string, userName: string) {
  const session = await onOpenDoc(guid, userName)
  const awareness = session.me.awareness(session.doc)
  awareness.setLocalStateField('user', session.me.meta)
  // Adds to what the telefunction returned, which is what `close()` takes
  return Object.assign(session, { awareness })
}

function peerNames(awareness: Awareness): string[] {
  const names: string[] = []
  for (const state of awareness.getStates().values()) {
    const user = (state as { user?: { name?: string } } | undefined)?.user
    if (user?.name) names.push(user.name)
  }
  return names.sort()
}

function waitFor(predicate: () => boolean, timeoutMs = 10_000): Promise<void> {
  if (predicate()) return Promise.resolve()
  return new Promise((resolve, reject) => {
    const start = Date.now()
    const timer = setInterval(() => {
      if (predicate()) {
        clearInterval(timer)
        resolve()
        return
      }
      if (Date.now() - start > timeoutMs) {
        clearInterval(timer)
        reject(new Error('Timed out waiting for Yjs state'))
      }
    }, 25)
  })
}

async function waitForAsync(predicate: () => Promise<boolean>): Promise<void> {
  while (!(await predicate())) await new Promise((resolve) => setTimeout(resolve, 25))
}

function YjsDemo() {
  const [result, setResult] = useState('')
  const [hydrated, setHydrated] = useState(false)
  const sessionRef = useRef<OpenedSession | null>(null)
  useEffect(() => setHydrated(true), [])

  function publishTabState(session: OpenedSession, closed = false) {
    setResult(
      JSON.stringify({
        peers: peerNames(session.awareness),
        text: session.doc.getText('content').toString(),
        closed,
      }),
    )
  }

  async function runJoin() {
    setResult('')
    const params = new URLSearchParams(location.search)
    const guid = params.get('guid') ?? `yjs-collab-${crypto.randomUUID()}`
    const user = params.get('user') ?? 'Alice'
    const session = await openDoc(guid, user)
    sessionRef.current = session
    const sync = () => publishTabState(session)
    session.doc.getText('content').observe(sync)
    session.awareness.on('change', sync)
    sync()
  }

  function runWrite() {
    const session = sessionRef.current
    if (!session) return
    const textToAdd = new URLSearchParams(location.search).get('write') ?? 'hello'
    const text = session.doc.getText('content')
    text.insert(text.length, textToAdd)
    if (textToAdd === 'hello') session.awareness.setLocalStateField('user', { name: 'Alice (editing)' })
  }

  async function runLeave() {
    const session = sessionRef.current
    if (!session) return
    sessionRef.current = null
    await close(session)
    publishTabState(session, true)
  }

  async function runReadOnly() {
    setResult('')
    const guid = `yjs-readonly-${crypto.randomUUID()}`
    const session = await onOpenReadOnly(guid)
    try {
      const initialText = session.doc.getText('content').toString()
      session.doc.getText('content').insert(0, 'blocked-')
      await session.pushFromServer()
      await waitFor(() => session.doc.getText('content').toString().includes('server'))
      const serverText = await session.readServerText()
      const clientReceivedServerUpdate = session.doc.getText('content').toString().includes('server')
      setResult(JSON.stringify({ initialText, serverText, clientReceivedServerUpdate, done: true }))
    } finally {
      await close(session)
    }
  }

  /** Loses the right to edit in one doc, and to read in another. */
  async function runRevoke() {
    setResult('')
    const editor = await onOpenChecked(`yjs-revoke-edit-${crypto.randomUUID()}`)
    const reader = await onOpenChecked(`yjs-revoke-read-${crypto.randomUUID()}`)
    try {
      const closed = { editor: false, reader: false }
      editor.doc.on('destroy', () => (closed.editor = true))
      reader.doc.on('destroy', () => (closed.reader = true))

      const text = editor.doc.getText('content')
      text.insert(0, 'allowed')
      await waitForAsync(async () => (await editor.readServerText()) === 'allowed')
      await editor.revoke('edit')
      text.insert(0, 'refused ')
      await waitFor(() => closed.editor)
      const serverText = await editor.readServerText()

      await reader.revoke('read')
      await reader.pushFromServer()
      await waitFor(() => closed.reader)
      setResult(JSON.stringify({ serverText, readerText: reader.doc.getText('content').toString(), done: true }))
    } finally {
      await close(editor)
      await close(reader)
    }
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

      <button id="test-yjs-flush-close" onClick={() => void runFlushClose()}>
        Flush on close
      </button>

      <pre id="yjs-result">{result}</pre>
    </div>
  )
}
