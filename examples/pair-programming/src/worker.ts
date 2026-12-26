export { worker as default, TelefuncDurableObject, SavedDoc }
export type { Telefunctions }

import { env } from 'cloudflare:workers'
import { nanoid } from 'nanoid'
import { Abort, Channel, getContext, shield } from 'telefunc'
import { Telefunc } from 'telefunc/cloudflare'
import { Room } from '@telefunc/room'
import { readOnly } from '@telefunc/yjs'
import type { AwarenessPresence } from '@telefunc/yjs/awareness'
import '@telefunc/yjs/server'
import * as Y from 'yjs'
import { z } from 'zod'
import { Code, isOwnCaret, mayBecome, ProblemId, Report, RoomToOpen } from './checks'
import { authorOf, Draft } from './draft'
import { everySecond, LIMITS, perSecond } from './limits'
import type { Member } from './member'
import { metered, SocketMeter } from './meter'
import { SavedDoc } from './savedDoc'
import { openedOf, runsOf } from './shared'

type Telefunctions = typeof telefunctions
type Presence = { awareness?: AwarenessPresence }

const telefunctions = {
  /** All a page needs: who is in the room, the code they write, and what this page may do. */
  openRoom: shield(RoomToOpen, async ({ roomId, authorKey, name }) => {
    const { visitor } = getContext<{ visitor: string }>()
    const { success } = await env.Openings.limit({ key: visitor })
    if (!success) throw Abort('You opened many rooms in a short time. Please wait a minute.')

    const { id, state } = await openSaved(roomId)
    const author = await authorOf(authorKey)
    const room = await Room.getOrCreate<{}, Member, never, Presence>(id)
    // A page that comes back takes its own place, which the room may still keep for it
    const identity = String(author)
    await Room.removeParticipant(id, { identity })
    const saved = env.SavedDoc.getByName(id)
    const others = () => membersOf(room).filter((member) => member.author !== author)
    const me = await room.join({ identity, meta: await saved.seat(author, others(), name) })
    if (room.count > LIMITS.people) {
      await me.leave()
      throw Abort('This room is full. You can open a new one.')
    }

    const doc = new Y.Doc({ guid: id })
    Y.applyUpdate(doc, state)
    const draft = new Draft(doc, author)
    const save = everySecond(() => saved.save(Y.encodeStateAsUpdate(doc)))

    const mayMove = perSecond(LIMITS.presencePerSecond)
    Room.allow(room, {
      meta: (from, meta) => mayBecome(meta, from.meta, others()),
      presence: (from, { awareness = {} }) => mayMove() && isOwnCaret(awareness, from.meta, id),
    })

    const mayEdit = perSecond(LIMITS.editsPerSecond)
    const mayAct = perSecond(LIMITS.actionsPerSecond)
    const mayReport = perSecond(LIMITS.reportsPerSecond)
    const by = () => ({ id: me.id, name: me.meta.name })

    // The page gets every change through `doc`, and sends its own through `edits`, which checks them.
    const edits = new Channel()
    let isGone = false
    edits.listenBinary(async (update) => {
      if (isGone || !mayEdit() || !draft.accepts(update)) {
        isGone = true
        const reason = 'This room has no use, or no space, for what this page sent. You can open a new one.'
        await Room.removeParticipant(id, { id: me.id, reason })
        throw Abort(reason)
      }
      Y.applyUpdate(doc, update)
      save()
      return true
    })

    return {
      room,
      me,
      doc: readOnly(doc),
      edits: edits.client,
      openProblem: shield(ProblemId, async (problemId) => {
        if (!mayAct()) return
        openedOf(doc).set('last', { problemId, by: by() })
        save()
      }),
      startRun: shield(ProblemId, Code, async (problemId, code) => {
        if (!mayAct()) return
        const startedAt = Date.now()
        const report: Report = { status: 'running', note: '', results: [], logs: [] }
        runsOf(doc).set(problemId, { ...report, startedAt, by: by(), code })
        return startedAt
      }),
      /** Tells everyone how the run goes that this page started at `startedAt`. */
      reportRun: shield(ProblemId, z.number(), Report, async (problemId, startedAt, report) => {
        if (!mayReport()) return
        const run = runsOf(doc).get(problemId)
        if (run?.status !== 'running' || run.by.id !== me.id || run.startedAt !== startedAt) return
        runsOf(doc).set(problemId, { ...run, ...report })
        save()
      }),
      /** Stops a run, whoever started it. */
      stopRun: shield(ProblemId, async (problemId) => {
        if (!mayAct()) return
        const run = runsOf(doc).get(problemId)
        if (run?.status !== 'running') return
        runsOf(doc).set(problemId, { ...run, status: 'stopped', note: `${me.meta.name} stopped it` })
        save()
      }),
    }
  }),
}

function membersOf(room: Room<{}, Member, never, Presence>): readonly Member[] {
  return room.getParticipants().map(({ meta }) => meta)
}

/** Only the server makes room ids, so nobody can guess one, or prepare a room under an id of their choice. */
async function openSaved(roomId: string | undefined): Promise<{ id: string; state: Uint8Array }> {
  const id = roomId ?? nanoid()
  const saved = env.SavedDoc.getByName(id)
  if (!roomId) return { id, state: await saved.create() }
  const state = await saved.load()
  if (state) return { id, state }
  throw Abort(`This room is gone: rooms are deleted ${LIMITS.savedDays} days after their last edit.`)
}

const telefunc = new Telefunc({
  telefunctions,
  context: (request) => ({ visitor: visitorOf(request) }),
})

/** Telefunc's, behind a limit on what one WebSocket may send. */
class TelefuncDurableObject extends telefunc.TelefuncDurableObject {
  private readonly meter = new SocketMeter()

  webSocketMessage(socket: WebSocket, message: string | ArrayBuffer) {
    if (!this.meter.accepts(socket, message)) return socket.close(1009, 'Too much at once')
    return super.webSocketMessage?.(socket, message)
  }
}

const worker = {
  async fetch(request: Request, env: Env) {
    const { success } = await env.Requests.limit({ key: visitorOf(request) })
    if (!success) return new Response('Too many requests', { status: 429 })
    try {
      const response = await telefunc.serve({ request: metered(request), env })
      return response ?? new Response('Not found', { status: 404 })
    } catch {
      return new Response('Too much at once', { status: 413 })
    }
  },
}

function visitorOf(request: Request): string {
  return request.headers.get('cf-connecting-ip') ?? 'local'
}
