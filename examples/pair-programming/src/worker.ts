export { worker as default, TelefuncDurableObject, SavedDoc }
export type { Telefunctions }

import { env } from 'cloudflare:workers'
import { nanoid } from 'nanoid'
import { Abort, config, getContext, shield } from 'telefunc'
import { Telefunc } from 'telefunc/cloudflare'
import { Room } from '@telefunc/room'
import { Doc } from '@telefunc/yjs'
import type { AwarenessPresence } from '@telefunc/yjs/awareness'
import '@telefunc/yjs/server'
import { z } from 'zod'
import { Code, isOwnCaret, keepUsable, mayBecome, ProblemId, Report, RoomToOpen } from './checks'
import { LIMITS, perSecond, sleep, spaceIn } from './limits'
import { authorOf, type Member } from './member'
import { SavedDoc, type DocName } from './savedDoc'
import { openedOf, runsOf } from './shared'

type Telefunctions = typeof telefunctions
type Presence = { awareness?: AwarenessPresence }

const ROOM_IS_GONE = `This room is gone: rooms are deleted ${LIMITS.savedHours} hours after their last edit.`
const ROOM_HAS_NO_SPACE = 'This room has no space for what this page sent. You can open a new one.'

const telefunctions = {
  /** All a page needs: who is in the room, the code they write, how far they are, and what this page may do. */
  openRoom: shield(RoomToOpen, async ({ roomId, authorKey, name }) => {
    const { visitor } = getContext<{ visitor: string }>()
    const { success } = await env.Openings.limit({ key: visitor })
    if (!success) throw Abort('You opened many rooms in a short time. Please wait a minute.')

    // Only the server makes room ids, so nobody can guess one, or prepare a room under an id of their choice
    const id = roomId ?? nanoid()
    const saved = env.SavedDoc.getByName(id)
    if (!roomId) await saved.create()
    else if (!(await saved.exists())) throw Abort(ROOM_IS_GONE)
    const [doc, progress] = await Promise.all([openDoc(id, 'code'), openDoc(id, 'progress')])

    const author = await authorOf(authorKey)
    const room = await Room.getOrCreate<{}, Member, never, Presence>(id)
    // A page that comes back takes its own place, which the room may still keep for it
    const identity = String(author)
    await Room.removeParticipant(id, { identity })
    const others = () => membersOf(room).filter((member) => member.author !== author)
    const me = await room.join({ identity, meta: await saved.seat(author, others(), name) })
    if (room.count > LIMITS.people) {
      await me.leave()
      throw Abort('This room is full. You can open a new one.')
    }

    const mayMove = perSecond(LIMITS.presencePerSecond)
    Room.allow(room, {
      meta: (from, meta) => mayBecome(meta, from.meta, others()),
      presence: (from, { awareness = {} }) => mayMove() && isOwnCaret(awareness, from.meta, doc.guid),
    })

    keepUsable(doc)
    const mayEdit = perSecond(LIMITS.editsPerSecond)
    const hasSpace = spaceIn(doc)
    let isFull = false
    Doc.allow(doc, {
      edit: async () => {
        // Edits that come too fast wait, as a page that was offline sends many at once
        while (!mayEdit()) await sleep(100)
        if (isFull) return false
        isFull = !hasSpace()
        if (isFull) await Room.removeParticipant(id, { id: me.id, reason: ROOM_HAS_NO_SPACE })
        return !isFull
      },
    })

    const mayAct = perSecond(LIMITS.actionsPerSecond)
    const mayReport = perSecond(LIMITS.reportsPerSecond)
    const by = () => ({ id: me.id, name: me.meta.name })

    return {
      room,
      me,
      doc,
      progress,
      openProblem: shield(ProblemId, async (problemId) => {
        if (!mayAct()) return
        openedOf(progress).set('last', { problemId, by: by() })
      }),
      startRun: shield(ProblemId, Code, async (problemId, code) => {
        if (!mayAct()) return
        const startedAt = Date.now()
        const report: Report = { status: 'running', note: '', results: [], logs: [] }
        runsOf(progress).set(problemId, { ...report, startedAt, by: by(), code })
        return startedAt
      }),
      /** Tells everyone how the run goes that this page started at `startedAt`. */
      reportRun: shield(ProblemId, z.number(), Report, async (problemId, startedAt, report) => {
        if (!mayReport()) return
        const run = runsOf(progress).get(problemId)
        if (run?.status !== 'running' || run.by.id !== me.id || run.startedAt !== startedAt) return
        runsOf(progress).set(problemId, { ...run, ...report })
      }),
      /** Stops a run, whoever started it. */
      stopRun: shield(ProblemId, async (problemId) => {
        if (!mayAct()) return
        const run = runsOf(progress).get(problemId)
        if (run?.status !== 'running') return
        runsOf(progress).set(problemId, { ...run, status: 'stopped', note: `${me.meta.name} stopped it` })
      }),
    }
  }),
}

function membersOf(room: Room<{}, Member, never, Presence>): readonly Member[] {
  return room.getParticipants().map(({ meta }) => meta)
}

/** A document of the room, which its `SavedDoc` keeps. */
function openDoc(roomId: string, name: DocName): Promise<Doc> {
  const saved = env.SavedDoc.getByName(roomId)
  return Doc.open(`${name}:${roomId}`, {
    load: () => saved.load(name),
    save: (bytes) => saved.save(name, bytes),
  })
}

config.maxPayloadSize = '128k'
const telefunc = new Telefunc({
  telefunctions,
  context: (request) => ({ visitor: visitorOf(request) }),
})
const { TelefuncDurableObject } = telefunc

const worker = {
  async fetch(request: Request) {
    const { success } = await env.Requests.limit({ key: visitorOf(request) })
    if (!success) return new Response('Too many requests', { status: 429 })
    const response = await telefunc.serve({ request })
    return response ?? new Response('Not found', { status: 404 })
  },
}

function visitorOf(request: Request): string {
  return request.headers.get('cf-connecting-ip') ?? 'local'
}
