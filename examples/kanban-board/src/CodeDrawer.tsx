export { CodeDrawer }

import { useEffect, useRef, useState } from 'react'

// Curated high-level view of the server and browser code running this board, without public-demo moderation noise.
const SERVER_CODE = `export { TelefuncDurableObject, worker as default }
export type { Telefunctions }

import { env } from 'cloudflare:workers'
import { shield } from 'telefunc'
import { Telefunc } from 'telefunc/cloudflare'
import { liveDrizzle } from '@telefunc/live/drizzle'
import { Room } from '@telefunc/room'
import { eq } from 'drizzle-orm'
import { drizzle } from 'drizzle-orm/d1'
import { z } from 'zod'
import { tasks } from './schema'

type Telefunctions = typeof telefunctions
const db = () => liveDrizzle(drizzle(env.DB))

const telefunctions = {
  // Row-precise live SQL: only tabs viewing a board whose rows changed refetch.
  getTasks: shield(z.string(), (boardId) =>
    db().select().from(tasks).where(eq(tasks.boardId, boardId)).live(),
  ),

  // Realtime room on Durable Objects: roster + RAM-only participant presence.
  joinBoard: shield(z.string(), async (boardId) => {
    const room = await Room.getOrCreate<{}, {}, never, BoardPresence>(\`kanban:\${boardId}\`)
    const me = await room.join({ identity: randomAnimal() })
    return { room, me }
  }),

  createTask: shield({ boardId: z.string(), id: z.string().uuid(), task }, async ({ boardId, id, task }) => {
    await db().insert(tasks).values({ ...task, id, boardId, createdAt: Date.now() })
  }),
  moveTask: shield({ id: z.string(), status: z.enum(STATUSES) }, async ({ id, status }) => {
    await db().update(tasks).set({ status }).where(eq(tasks.id, id))
  }),
  deleteTask: shield(z.string(), async (id) => {
    await db().delete(tasks).where(eq(tasks.id, id))
  }),
}

const telefunc = new Telefunc({ telefunctions })
class TelefuncDurableObject extends telefunc.TelefuncDurableObject {}

const worker = {
  async fetch(request: Request, env: Env) {
    return (await telefunc.serve({ request, env })) ?? env.ASSETS.fetch(request)
  },
}`

const CLIENT_CODE = `import { useEffect, useState, useSyncExternalStore } from 'react'
import { useQuery, useSuspenseQuery } from '@tanstack/react-query'
import { live } from '@telefunc/live/tanstack-query'
import '@telefunc/room/client'
import type { ParticipantPresence } from '@telefunc/room/client'
import { createClient } from 'telefunc/client'
import type { Telefunctions } from './worker'

// Fully typed RPC client from the Worker's type alone — no codegen, no API routes.
const api = createClient<Telefunctions>()

function Board({ boardId }: { boardId: string }) {
  // Row-precise live SQL: refetches only when a write changes rows matching this boardId.
  const { data: tasks = [] } = useQuery({
    queryKey: ['tasks', boardId],
    queryFn: live(api.getTasks, boardId),
  })

  // Join the board's realtime room on Durable Objects.
  const { data: { room, me } } = useSuspenseQuery({
    queryKey: ['room', boardId],
    queryFn: () => api.joinBoard(boardId),
    staleTime: Infinity,
  })

  // Live online avatars — updates as people join and leave.
  const { participants } = useSyncExternalStore(room.onChange, room.snapshot)

  // Live cursors + dragged-card previews via ephemeral room presence (~30/s coalescing, instant for late joiners).
  const [presence, setPresence] = useState<readonly ParticipantPresence<{}, never, BoardPresence>[]>([])
  useEffect(() => room.onPresence(setPresence), [room])

  const onPointerMove = (cursor: Cursor) => me.updatePresence({ cursor })
  const onPointerLeave = () => me.setPresence(null)
  const onDragStart = (draggingId: string) => me.updatePresence({ draggingId })
  const onDragEnd = () => me.updatePresence({ draggingId: undefined })

  const moveTask = (id: string, status: Status) => api.moveTask({ id, status })
  const createTask = (id: string, task: TaskInput) => api.createTask({ boardId, id, task })
  const deleteTask = (id: string) => api.deleteTask(id)
}`

const FILES = [
  { name: 'src/worker.ts', environment: 'Server', code: SERVER_CODE },
  { name: 'src/Board.tsx', environment: 'Browser', code: CLIENT_CODE },
]

const TOKENS =
  /(\/\/.*|\/\*[\s\S]*?\*\/)|('(?:\\.|[^'\\])*'|"(?:\\.|[^"\\])*"|`(?:\\.|[^`\\])*`)|\b(export|import|from|const|let|type|class|extends|function|async|await|return|if|else|throw|try|catch|new|of|typeof|as)\b|\b(\d[\d_]*)\b|([A-Za-z_$][\w$]*)(?=\()/g
const TOKEN_CLASSES = ['comment', 'string', 'keyword', 'number', 'call']
const LEADING_INDENT = /^ */

/** High-level view of the server and browser code behind this board, side by side. */
function CodeDrawer({ onClose }: { onClose: () => void }) {
  const dialog = useRef<HTMLDialogElement>(null)
  useEffect(() => {
    dialog.current!.showModal()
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
            Live D1 queries with <code>@telefunc/live</code>, realtime presence and cursors with{' '}
            <code>@telefunc/room</code>, and typed RPCs with <code>shield()</code>.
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

type Token = { text: string; className: string | undefined }

/** The code's lines, each as its indentation and its highlighted tokens. */
function linesOf(code: string): { indent: number; tokens: Token[] }[] {
  const tokens: Token[] = []
  let last = 0
  for (const match of code.matchAll(TOKENS)) {
    tokens.push({ text: code.slice(last, match.index), className: undefined })
    const group = match.slice(1).findIndex((value) => value !== undefined)
    tokens.push({ text: match[0], className: `token-${TOKEN_CLASSES[group]}` })
    last = match.index + match[0].length
  }
  tokens.push({ text: code.slice(last), className: undefined })
  const lines: Token[][] = [[]]
  for (const { text, className } of tokens) {
    text.split('\n').forEach((piece, i) => {
      if (i > 0) lines.push([])
      if (piece) lines.at(-1)!.push({ text: piece, className })
    })
  }
  return lines.map((line) => {
    const indent = line[0]?.text.match(LEADING_INDENT)![0].length ?? 0
    if (indent) line[0] = { ...line[0]!, text: line[0]!.text.slice(indent) }
    return { indent, tokens: line }
  })
}
