export { worker as default, TelefuncDurableObject, SavedDoc }
export type { Telefunctions }

import { env } from 'cloudflare:workers'
import { nanoid } from 'nanoid'
import { Abort, config, getContext, shield } from 'telefunc'
import { Telefunc } from 'telefunc/cloudflare'
import { Room } from '@telefunc/room'
import { Doc } from '@telefunc/yjs'
import '@telefunc/yjs/server'
import { z } from 'zod'
import { Code, keepUsable, mayBecome, Presence, ProblemId, Report, RoomToOpen } from './checks'
import { LIMITS, perSecond, sleep, spaceIn } from './limits'
import { identityOf, type Member } from './member'
import { SavedDoc, type DocName } from './savedDoc'
import { openedOf, runsOf } from './shared'

type Telefunctions = typeof telefunctions
type PeopleRoom = Room<{}, Member, never, Presence>

const ROOM_IS_GONE = `This room is gone: rooms are deleted ${LIMITS.savedHours} hours after their last edit.`

const telefunctions = {
  /** All a page needs: who is in the room, the code they write, how far they are, and what this page may do. */
  openRoom: shield(RoomToOpen, async ({ roomId, visitorKey, name }) => {
    const { visitor } = getContext<{ visitor: string }>()
    const { success } = await env.Openings.limit({ key: visitor })
    if (!success) throw Abort('You opened many rooms in a short time. Please wait a minute.')

    // Only the server makes room ids, so nobody can guess one, or prepare a room under an id of their choice
    const id = roomId ?? nanoid()
    const saved = env.SavedDoc.getByName(id)
    if (!roomId) await saved.create()
    else if (!(await saved.exists())) throw Abort(ROOM_IS_GONE)

    const room: PeopleRoom = await Room.getOrCreate(id)
    const [doc, progress] = await Promise.all([openDoc(room, 'code'), openDoc(room, 'progress')])
    const identity = await identityOf(visitorKey)
    const others = () => {
      const people = room.getParticipants().filter((person) => person.identity !== identity)
      return people.map(({ meta }) => meta)
    }
    // A page that comes back takes its own place, which the room may still keep for it
    const me = await room.join({ identity, unique: 'replace', meta: await saved.seat(others(), name) })
    if (room.count > LIMITS.people) {
      await me.leave()
      throw Abort('This room is full. You can open a new one.')
    }

    const mayMove = perSecond(LIMITS.presencePerSecond)
    Room.allow(room, {
      presence: (_from, presence) => mayMove() && Presence.safeParse(presence).success,
      meta: (from, meta) => from.meta !== null && mayBecome(meta, from.meta, others()),
    })

    keepUsable(doc)
    const mayEdit = perSecond(LIMITS.editsPerSecond)
    const hasSpace = spaceIn(doc)
    Doc.allow(doc, {
      edit: async () => {
        // Edits that come too fast wait, as a page that was offline sends many at once
        while (!mayEdit()) await sleep(100)
        return hasSpace()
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

/** A document of the room, which its `SavedDoc` keeps. */
function openDoc(room: PeopleRoom, name: DocName): Promise<Doc> {
  const saved = env.SavedDoc.getByName(room.id)
  return Doc.open({
    room,
    name,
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
