export { CodeDrawer }

import { useEffect, useRef, useState } from 'react'
import { linesOf } from './utils/highlight'

// Minimalist high-level view of the Telefunc code running this board, without public-demo moderation noise.
const SERVER_CODE = `export { worker as default }
export type { Telefunctions }

import { env } from 'cloudflare:workers'
import { shield } from 'telefunc'
import { Telefunc } from 'telefunc/cloudflare'
import { liveDrizzle } from '@telefunc/live/drizzle/sqlite'
import { Room } from '@telefunc/room'
import { Doc } from '@telefunc/yjs'
import '@telefunc/yjs/server'
import { eq } from 'drizzle-orm'
import { drizzle } from 'drizzle-orm/d1'
import { z } from 'zod'
import { tasks } from './schema'

type Telefunctions = typeof telefunctions
const db = () => liveDrizzle(drizzle(env.DB))

const telefunctions = {
  // Row-precise live SQL: tabs viewing a board refetch automatically on writes.
  getTasks: shield(z.string(), (boardId) =>
    db().select().from(tasks).where(eq(tasks.boardId, boardId)).live(),
  ),

  // Realtime room on Durable Objects: avatars, live cursors, and drag previews.
  joinBoard: shield(z.string(), async (boardId) => {
    const room = await openRoom(boardId)
    Room.allow(room, { presence: true })
    const name = randomAnimal()
    const me = await room.join({ identity: name, meta: { name, color: colorOf(name) } })
    return { room, me }
  }),

  // Collaborative rich-text editor: a Yjs document in the board's room, saved to D1.
  openTask: shield(z.string(), async (id) => {
    const doc = await Doc.open({
      room: await openRoom(await boardOf(id)),
      name: id,
      load: () => loadTaskDoc(id),
      save: (bytes) => saveTaskDoc(id, bytes),
    })
    Doc.allow(doc, { edit: true })
    return doc
  }),

  createTask: shield({ boardId: z.string(), id: z.string().uuid(), task }, async ({ boardId, id, task }) => {
    await db().insert(tasks).values({ ...task, id, boardId, createdAt: Date.now() })
  }),
  moveTask: shield({ id: z.string(), status: z.enum(STATUSES) }, async ({ id, status }) => {
    await db().update(tasks).set({ status }).where(eq(tasks.id, id))
  }),
  deleteTask: shield(z.string(), async (id) => {
    await Doc.close({ room: \`kanban:\${await boardOf(id)}\`, name: id })
    await db().delete(tasks).where(eq(tasks.id, id))
  }),
}

const openRoom = (boardId: string) =>
  Room.getOrCreate<{}, CaretMeta, never, BoardPresence>(\`kanban:\${boardId}\`)

const telefunc = new Telefunc({ telefunctions })
export const TelefuncDurableObject = telefunc.TelefuncDurableObject

const worker = {
  async fetch(request: Request, env: Env) {
    return (await telefunc.serve({ request })) ?? env.ASSETS.fetch(request)
  },
}`

const CLIENT_CODE = `import { useEffect, useState, useSyncExternalStore } from 'react'
import { useQuery, useSuspenseQuery } from '@tanstack/react-query'
import { watch } from '@telefunc/live/tanstack-query'
import '@telefunc/live/wire'
import '@telefunc/room/client'
import '@telefunc/yjs/client'
import { createClient } from 'telefunc/client'
import type { LocalParticipant } from '@telefunc/room'
import { EditorContent, useEditor } from '@tiptap/react'
import StarterKit from '@tiptap/starter-kit'
import Collaboration from '@tiptap/extension-collaboration'
import CollaborationCaret from '@tiptap/extension-collaboration-caret'
import type { Telefunctions } from './worker'

// Fully typed RPC client from the Worker's type alone — no codegen, no API routes.
const api = createClient<Telefunctions>()

function Board({ boardId }: { boardId: string }) {
  // Live SQL query for this board.
  const { data: tasks = [] } = useQuery({
    queryKey: ['tasks', boardId],
    queryFn: watch(api.getTasks, boardId),
  })

  // Join the board's realtime room on Durable Objects.
  const { data: { room, me } } = useSuspenseQuery({
    queryKey: ['room', boardId],
    queryFn: () => api.joinBoard(boardId),
    staleTime: 'static',
  })

  // Online avatars + live cursors and drag previews via room presence.
  const { participants } = useSyncExternalStore(room.onChange, room.snapshot)
  const [presence, setPresence] = useState([])
  useEffect(() => room.onPresence(setPresence), [room])

  const onPointerMove = (cursor: Cursor) => me.updatePresence({ cursor })
  const onDragStart = (draggingId: string) => me.updatePresence({ draggingId })
  const onDragEnd = () => me.updatePresence({ draggingId: undefined })
}

function TaskEditor({ taskId, me }: { taskId: string; me: LocalParticipant }) {
  // A Yjs Y.Doc, synced live across tabs and DOs.
  const { data: doc } = useSuspenseQuery({
    queryKey: ['task-doc', taskId],
    queryFn: () => api.openTask(taskId),
    staleTime: 'static',
    gcTime: 0,
  })

  const editor = useEditor({
    extensions: [
      StarterKit.configure({ undoRedo: false }),
      Collaboration.configure({ document: doc, field: 'description' }),
      // Everyone's caret, through the board's room.
      CollaborationCaret.configure({ provider: { awareness: doc.awareness(me) } }),
    ],
  })

  return <EditorContent editor={editor} />
}`

const FILES = [
  { name: 'src/worker.ts', environment: 'Cloudflare Worker', code: SERVER_CODE },
  { name: 'src/Board.tsx', environment: 'Browser', code: CLIENT_CODE },
]

/** Minimalist high-level server and browser code running this board, side by side. */
function CodeDrawer({ onClose }: { onClose: () => void }) {
  const dialog = useRef<HTMLDialogElement>(null)
  useEffect(() => {
    const el = dialog.current
    if (!el) throw new Error('Missing dialog element.')
    if (!el.open) el.showModal()
  }, [])
  return (
    <dialog
      ref={dialog}
      className="drawer"
      aria-labelledby="drawer-title"
      onCancel={(event) => {
        event.preventDefault()
        onClose()
      }}
    >
      <header className="drawer__header">
        <div>
          <h2 id="drawer-title">The code behind this board</h2>
          <p>
            Live D1 queries with <code>@telefunc/live</code>, cursors with <code>@telefunc/room</code>, collaborative
            TipTap editing of a Yjs document with <code>@telefunc/yjs</code>, and typed RPCs with <code>shield()</code>.{' '}
            <a
              href="https://github.com/telefunc/telefunc/tree/main/examples/kanban-board"
              target="_blank"
              rel="noopener noreferrer"
            >
              Full source on GitHub
            </a>
          </p>
        </div>
        <button type="button" className="icon-button" aria-label="Close" onClick={onClose}>
          <svg width="16" height="16" viewBox="0 0 16 16" aria-hidden>
            <path d="M4 4l8 8M12 4l-8 8" stroke="currentColor" strokeWidth="1.5" />
          </svg>
        </button>
      </header>
      <div className="drawer__files">
        {FILES.map((file) => (
          <CodeFile key={file.name} {...file} />
        ))}
      </div>
    </dialog>
  )
}

function CodeFile({ name, environment, code }: { name: string; environment: string; code: string }) {
  const [copied, setCopied] = useState<boolean>()
  async function copy() {
    try {
      await navigator.clipboard.writeText(code)
      setCopied(true)
    } catch {
      setCopied(false)
    }
  }
  return (
    <section className="code-file">
      <header className="code-file__header">
        <span className="code-file__name">{name}</span>
        {environment}
        <button type="button" className="button button--ghost" onClick={copy}>
          {copied === undefined ? 'Copy' : copied ? 'Copied' : 'Copy failed'}
        </button>
      </header>
      <pre className="code">
        {linesOf(code).map(({ indent, tokens }, i) => (
          // A long line wraps under its own indentation.
          <code key={i} className="code__line" style={{ paddingLeft: `${indent + 2}ch` }}>
            {tokens.map(({ text, className }, j) => (
              <span key={j} className={className}>
                {text}
              </span>
            ))}
          </code>
        ))}
      </pre>
    </section>
  )
}
