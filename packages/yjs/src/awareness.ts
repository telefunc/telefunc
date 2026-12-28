export type { AwarenessPresence }

import type { LocalParticipant, ParticipantMeta, PresenceState } from '@telefunc/room'
import { defineOwnMethod, onPresence } from '@telefunc/room/__internal'
import { createEncoder, toUint8Array, writeVarString, writeVarUint } from 'lib0/encoding'
import { Awareness, applyAwarenessUpdate, removeAwarenessStates } from 'y-protocols/awareness'
import type * as Y from 'yjs'
import { whileHeld } from './whileHeld.js'

type AwarenessState = Record<string, unknown>

/** What a participant shows in each document they have open, by its `guid` and `clientID`: the `awareness` field of
 *  their presence. */
type AwarenessPresence = Record<string, Record<string, AwarenessState>>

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

/** By its doc, the awareness that is in use. An editor keeps the one it was given, so the next `me` takes it over. */
const inUse = new WeakMap<Y.Doc, { awareness: Awareness; letGo: (awareness: Awareness) => void }>()
const forget = ({ doc }: Awareness) => inUse.delete(doc)

// A page that drops its document without closing it no longer has it open
const dropped = new FinalizationRegistry<() => void>((stop) => stop())

function createAwareness(me: Me, doc: Y.Doc): Awareness {
  const earlier = inUse.get(doc)
  earlier?.letGo(earlier.awareness)
  const awareness = earlier?.awareness ?? new Awareness(doc)
  // The room knows who is online, so nobody needs to repeat an unchanged state, nor times out for not doing so
  clearInterval(awareness._checkInterval)

  const { guid } = doc
  const { clientID } = awareness
  const shareLocalState = whileHeld(awareness, (awareness, _changes: unknown, origin: unknown) => {
    if (origin === 'local') share(me, guid, clientID, awareness.getLocalState())
  })
  awareness.on('change', shareLocalState)
  share(me, guid, clientID, awareness.getLocalState())
  const shown = new Map<number, AwarenessState>()
  const stopFollowing = onPresence(
    me,
    whileHeld(awareness, (awareness, presence) => {
      const inDoc = new Map<number, AwarenessState>()
      for (const { participant, state } of presence) {
        if (participant.id === me.id) continue
        for (const [key, shownState] of Object.entries(state.awareness?.[guid] ?? {})) {
          const id = Number(key)
          // A page can send any key, and lib0 never finishes writing `Infinity`
          if (Number.isSafeInteger(id)) inDoc.set(id, shownState)
        }
      }
      // Left there by an earlier `me` of this page, for as long as the room keeps it
      inDoc.delete(clientID)
      show(awareness, shown, inDoc)
    }),
  )
  const letGo = (awareness: Awareness) => {
    awareness.off('change', shareLocalState)
    awareness.off('destroy', stop)
    stop()
    show(awareness, shown, new Map())
  }
  const stopOnLeave = me.onLeave(
    whileHeld(awareness, (awareness, { type }) => {
      if (type === 'disconnected') letGo(awareness)
      else awareness.destroy()
    }),
  )
  // Holds no awareness, which would otherwise never be collected
  const stop = () => {
    dropped.unregister(stop)
    stopFollowing()
    stopOnLeave()
    share(me, guid, clientID, null)
  }
  awareness.on('destroy', stop)
  awareness.on('destroy', forget)
  dropped.register(awareness, stop, stop)
  inUse.set(doc, { awareness, letGo })
  return awareness
}

function share(me: Me, guid: string, clientID: number, state: AwarenessState | null): void {
  const awareness: AwarenessPresence = { ...me.presence?.awareness }
  const states = { ...awareness[guid] }
  // Gone already where the app replaced its whole presence
  if (!state && !states[clientID]) return
  // As JSON, which Yjs sends too: an editor's caret position is a class instance
  if (state) states[clientID] = JSON.parse(JSON.stringify(state))
  else delete states[clientID]
  if (Object.keys(states).length > 0) awareness[guid] = states
  else delete awareness[guid]
  me.updatePresence({ awareness })
}

/** Makes `awareness` show `states` and nobody else, `shown` being what it showed. */
function show(awareness: Awareness, shown: Map<number, AwarenessState>, states: Map<number, AwarenessState>): void {
  const changed = [...states].filter(([id, state]) => shown.get(id) !== state)
  const gone = [...shown.keys()].filter((id) => !states.has(id))
  removeAwarenessStates(awareness, gone, 'room')
  for (const id of gone) shown.delete(id)

  const encoder = createEncoder()
  writeVarUint(encoder, changed.length)
  for (const [id, state] of changed) {
    writeVarUint(encoder, id)
    writeVarUint(encoder, (awareness.meta.get(id)?.clock ?? 0) + 1)
    writeVarString(encoder, JSON.stringify(state))
    shown.set(id, state)
  }
  applyAwarenessUpdate(awareness, toUint8Array(encoder), 'room')
}
