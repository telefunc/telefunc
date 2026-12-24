export type { AwarenessPresence }

import type { LocalParticipant, ParticipantMeta, PresenceState } from '@telefunc/room'
import { defineOwnMethod, onPresence } from '@telefunc/room/__internal'
import { createEncoder, toUint8Array, writeVarString, writeVarUint } from 'lib0/encoding'
import { Awareness, applyAwarenessUpdate } from 'y-protocols/awareness'
import type * as Y from 'yjs'
import { whileHeld } from './whileHeld.js'

type AwarenessState = Record<string, unknown>

/** What a participant shows in each document, by its `guid`: the `awareness` field of their presence. */
type AwarenessPresence = Record<string, { clientID: number; state: AwarenessState }>

/** A room whose own presence type has no `awareness: AwarenessPresence` would refuse it. */
type SharesAwareness = { updatePresence: (presence: { awareness: AwarenessPresence }) => void }

declare module '@telefunc/room' {
  interface LocalParticipant<P extends ParticipantMeta, Pub, Pres extends PresenceState> {
    /** The Yjs awareness of `doc`: who of the room has it open, and what they show there, such as their caret.
     *  The same one each time you ask, until you leave the room or `doc` closes. */
    awareness(this: SharesAwareness, doc: Y.Doc): Awareness
  }
}

type Me = LocalParticipant<ParticipantMeta, unknown, { awareness?: AwarenessPresence }>

const awarenesses = new WeakMap<Me, WeakMap<Y.Doc, Awareness>>()

defineOwnMethod('awareness', function (this: Me, doc: Y.Doc) {
  const ofMe = awarenesses.get(this) ?? new WeakMap<Y.Doc, Awareness>()
  awarenesses.set(this, ofMe)
  const awareness = ofMe.get(doc) ?? createAwareness(this, doc)
  ofMe.set(doc, awareness)
  return awareness
})

// A page that drops its document without closing it no longer has it open
const dropped = new FinalizationRegistry<() => void>((stop) => stop())

function createAwareness(me: Me, doc: Y.Doc): Awareness {
  const awareness = new Awareness(doc)
  // The room knows who is online, so nobody needs to repeat an unchanged state, nor times out for not doing so
  clearInterval(awareness._checkInterval)
  shareLocalState(me, awareness)

  const { guid } = doc
  const { clientID } = awareness
  const meId = me.id
  const shown = new Map<number, AwarenessState>()
  const stopFollowing = onPresence(
    me as LocalParticipant,
    whileHeld(awareness, (awareness, presence) => {
      const inDoc = new Map<number, AwarenessState>()
      for (const { participant, state } of presence) {
        if (participant.id === meId) continue
        const entry = (state as { awareness?: AwarenessPresence }).awareness?.[guid]
        if (entry) inDoc.set(entry.clientID, entry.state)
      }
      show(awareness, shown, inDoc)
    }),
  )
  const stopOnLeave = me.onLeave(whileHeld(awareness, (awareness) => awareness.destroy()))
  // Holds no awareness, which would otherwise never be collected
  const stop = () => {
    stopFollowing()
    stopOnLeave()
    share(me, guid, clientID, null)
  }
  awareness.on('destroy', stop)
  dropped.register(awareness, stop)
  return awareness
}

function shareLocalState(me: Me, awareness: Awareness): void {
  const shareNow = () => share(me, awareness.doc.guid, awareness.clientID, awareness.getLocalState())
  awareness.on('change', (_changes: unknown, origin: unknown) => {
    if (origin === 'local') shareNow()
  })
  shareNow()
}

function share(me: Me, guid: string, clientID: number, state: AwarenessState | null): void {
  const { [guid]: current, ...others } = me.presence?.awareness ?? {}
  // As JSON, which Yjs sends too: an editor's caret position is a class instance
  if (state)
    me.updatePresence({ awareness: { ...others, [guid]: { clientID, state: JSON.parse(JSON.stringify(state)) } } })
  else if (current?.clientID === clientID) me.updatePresence({ awareness: others })
}

/** Makes `awareness` show `states` and nobody else, `shown` being what it showed. */
function show(awareness: Awareness, shown: Map<number, AwarenessState>, states: Map<number, AwarenessState>): void {
  const changed = [...states].filter(([id, state]) => shown.get(id) !== state)
  const gone = [...shown.keys()].filter((id) => !states.has(id))
  if (changed.length + gone.length === 0) return

  const encoder = createEncoder()
  writeVarUint(encoder, changed.length + gone.length)
  const write = (id: number, state: AwarenessState | null) => {
    writeVarUint(encoder, id)
    writeVarUint(encoder, (awareness.meta.get(id)?.clock ?? 0) + 1)
    writeVarString(encoder, JSON.stringify(state))
  }
  for (const [id, state] of changed) {
    write(id, state)
    shown.set(id, state)
  }
  for (const id of gone) {
    write(id, null)
    shown.delete(id)
  }
  applyAwarenessUpdate(awareness, toUint8Array(encoder), 'room')
}
