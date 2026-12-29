export { awarenessOf, watchingAwareness }

import type { LocalParticipant, RoomSnapshotView } from '@telefunc/room'
import { followRoom, roomOfHeld } from '@telefunc/room/__internal'
import { createEncoder, toUint8Array, writeVarString, writeVarUint } from 'lib0/encoding'
import { Awareness, applyAwarenessUpdate, removeAwarenessStates } from 'y-protocols/awareness'
import { STATE_MAX_LENGTH } from './carets.js'
import type { PageDoc } from './PageDoc.js'
import { assertUsage } from './permissions.js'
import { whileHeld } from './whileHeld.js'

type Me = Pick<LocalParticipant, 'id' | 'onLeave'>
/** What a participant shows: the state their editor set, as JSON, and the participant's `meta`. */
type Shown = { state: string; meta: unknown }

const awarenesses = new WeakMap<Me, WeakMap<PageDoc, Awareness>>()
const watching = new WeakMap<PageDoc, Awareness>()

// A page that drops its doc without closing it no longer has it open
const dropped = new FinalizationRegistry<() => void>((stop) => stop())

/** The awareness of `me` in `doc`, whose local state the others see. */
function awarenessOf(doc: PageDoc, me: Me): Awareness {
  const ofMe = awarenesses.get(me) ?? new WeakMap<PageDoc, Awareness>()
  awarenesses.set(me, ofMe)
  const existing = ofMe.get(doc)
  if (existing) return existing

  const { _carets: carets } = doc
  const { id } = me
  const roomId = roomOfHeld(id)
  // Of one that left, no room is known
  assertUsage(!roomId || roomId === carets.roomId, 'doc.awareness(me): `me` should be in the room of the doc')
  const awareness = new Awareness(doc)
  const end = follow(doc, awareness)
  awareness.on('change', (_changes: unknown, origin: unknown) => {
    if (origin === 'local') carets.show([id, awareness.clientID, localStateOf(awareness)])
  })
  carets.show([id, awareness.clientID, localStateOf(awareness)])
  const stopWaiting = me.onLeave(end)
  awareness.on('destroy', () => {
    stopWaiting()
    ofMe.delete(doc)
  })
  ofMe.set(doc, awareness)
  return awareness
}

/** As JSON, which Yjs sends too: an editor's caret position is a class instance. */
function localStateOf(awareness: Awareness): string | null {
  const state = awareness.getLocalState()
  if (state === null) return null
  const json = JSON.stringify(state)
  assertUsage(
    json.length <= STATE_MAX_LENGTH,
    `The state in doc.awareness(me) should be at most ${STATE_MAX_LENGTH} characters of JSON`,
  )
  return json
}

/** The awareness of `doc` for a page that watches: what an editor sets there is shown to nobody. */
function watchingAwareness(doc: PageDoc): Awareness {
  const existing = watching.get(doc)
  if (existing) return existing
  const awareness = new Awareness(doc)
  awareness.setLocalState(null)
  follow(doc, awareness)
  awareness.on('destroy', () => watching.delete(doc))
  watching.set(doc, awareness)
  return awareness
}

/** Shows the others' carets in `awareness` until it is destroyed, which the returned function does. */
function follow(doc: PageDoc, awareness: Awareness): () => void {
  const { _carets: carets } = doc
  assertUsage(carets.isOnPage, 'Call doc.awareness() on the page')
  // The room knows who is online, so nobody needs to repeat an unchanged state, nor times out for not doing so
  clearInterval(awareness._checkInterval)
  const shown = new Map<number, Shown>()
  const end = whileHeld(awareness, (awareness) => {
    show(awareness, shown, new Map())
    awareness.destroy()
  })
  let room: RoomSnapshotView | undefined
  const update = whileHeld(awareness, (awareness) => {
    if (room) show(awareness, shown, shownIn(room, doc))
  })
  const stopRoom = followRoom(carets.roomId, (snapshot) => {
    room = snapshot
    if (room.isClosed) end()
    else update()
  })
  assertUsage(stopRoom !== null, 'doc.awareness() needs the room of the doc on the page: return { room, doc }')
  const stopWatching = carets.watch(update)
  // Holds no awareness, which would otherwise never be collected
  const stop = () => {
    dropped.unregister(stop)
    stopRoom()
    stopWatching()
  }
  awareness.on('destroy', stop)
  dropped.register(awareness, stop, stop)
  return end
}

/** The carets of others by Yjs client. Of two participants with one ID, as when a page lost its server and joined
 *  again, it is the one who joined last. */
function shownIn(room: RoomSnapshotView, doc: PageDoc): Map<number, Shown> {
  const shown = new Map<number, Shown>()
  const participants = [...room.participants].sort((a, b) => a.joinedAt - b.joinedAt)
  for (const { id, meta } of participants) {
    const caret = doc._carets.others.get(id)
    if (!caret) continue
    const [, clientID, state] = caret
    if (state !== null && clientID !== doc.clientID) shown.set(clientID, { state, meta })
  }
  return shown
}

/** Makes `awareness` show `next` and nobody else, `shown` being what it showed. */
function show(awareness: Awareness, shown: Map<number, Shown>, next: Map<number, Shown>): void {
  const changed = [...next].filter(([id, { state, meta }]) => {
    const before = shown.get(id)
    return before?.state !== state || before.meta !== meta
  })
  const gone = [...shown.keys()].filter((id) => !next.has(id))
  removeAwarenessStates(awareness, gone, 'room')
  for (const id of gone) shown.delete(id)

  const encoder = createEncoder()
  writeVarUint(encoder, changed.length)
  for (const [id, caret] of changed) {
    writeVarUint(encoder, id)
    writeVarUint(encoder, (awareness.meta.get(id)?.clock ?? 0) + 1)
    writeVarString(encoder, JSON.stringify(named(caret)))
    shown.set(id, caret)
  }
  applyAwarenessUpdate(awareness, toUint8Array(encoder), 'room')
}

/** The state with the participant's `meta` as its `user`, so that nobody shows a caret under someone else's name. */
function named({ state, meta }: Shown): Record<string, unknown> {
  const { user, ...rest } = fieldsOf(state)
  return { ...rest, user: Object.assign({}, user, meta) }
}

/** A page can send anything as its state. */
function fieldsOf(json: string): Record<string, unknown> {
  try {
    return { ...JSON.parse(json) }
  } catch {
    return {}
  }
}
