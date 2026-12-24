export {
  defineParticipantField,
  defineOwnMethod,
  sendPrivate,
  watchersOf,
  onPresence,
  participantFields,
  ownMethods,
  fieldValue,
  ownFieldValue,
  localParticipantKey,
}
export type { ParticipantField, ParticipantFieldView, LocalBacking }

import { assert } from '../utils/assert.js'
import { getGlobalObject } from '../utils/getGlobalObject.js'
import { freezeMeta } from './freezeMeta.js'
import { ownMessage, recipientId } from './arguments.js'
import type { ListenerOptions } from './disposer.js'
import type {
  LocalParticipant,
  ParticipantMeta,
  ParticipantPresence,
  PresenceState,
  Room,
  Sender,
  TracksWatchers,
} from '../types.js'

/** What a package's field gets on each view of a room: the room, how to set a member's
 *  value there, and the package's messages. */
type ParticipantFieldView<T> = {
  room: Omit<Room, 'join' | 'getParticipants' | 'getParticipant'>
  /** Keeps a copy of `value`, frozen deeply; a value equal to the member's changes
   *  nothing, and one for a member the view doesn't know is dropped: the package's
   *  source sets it again with the member. */
  set(memberId: string, value: T): void
  /** The package's messages (`sendPrivate()`) to a member joined through this view, or on
   *  a page to a `me` of this room returned alone, by the sender's id. */
  onPrivate(callback: (from: string, data: unknown) => void): () => void
}

/** A value a package keeps on every participant: `initial` until the package sets one,
 *  and `attach`, which runs on each view of a room while it is in use (a page's until it
 *  closes, a server's while something besides the field observes it), registers its
 *  listeners before it returns, and returns what removes them. */
type ParticipantField<T> = {
  initial: T
  attach(view: ParticipantFieldView<T>): () => void
}

type OwnMethod = (this: LocalParticipant, ...args: any[]) => unknown

const localParticipantKey: unique symbol = Symbol.for('telefunc.room.localParticipantKey')
type LocalBacking = {
  watchersOf(tracks: readonly string[]): TracksWatchers
  sendPrivate(to: string, field: string, data: unknown): Promise<void>
  onPresence(callback: (presence: readonly ParticipantPresence[]) => void, options?: ListenerOptions): () => void
}

/** The key also reads through the tether proxy over a participant returned
 *  directly to a browser. */
function backingOf(me: LocalParticipant): LocalBacking {
  const backing = (me as LocalParticipant & { [localParticipantKey]?: LocalBacking })[localParticipantKey]
  assert(backing)
  return backing
}

// One registry for every copy of Room in the process: a second copy of the
// package defines its fields again.
function createGlobalObject() {
  return {
    fields: new Map<string, ParticipantField<unknown>>(),
    /** What every `me` inherits, so that one made before a package was loaded gets its methods too. */
    ownMethods: {} as Record<string, OwnMethod>,
  }
}
declare module '../utils/getGlobalObject.js' {
  interface GlobalObjects {
    'shared/participantFields.ts': ReturnType<typeof createGlobalObject>
  }
}
const { fields, ownMethods } = getGlobalObject('shared/participantFields.ts', createGlobalObject)
const participantFields: ReadonlyMap<string, ParticipantField<unknown>> = fields

/** `name` on every participant, and on every participant of `room.snapshot()`, as the
 *  package sets it. A name defined already keeps its first definition, as every copy of
 *  the package in the process shares the field. */
function defineParticipantField<T>(name: string, field: ParticipantField<T>): void {
  if (fields.has(name)) return
  fields.set(name, {
    initial: ownFieldValue(field.initial),
    attach: (view) => field.attach(view),
  })
}

/** `me[name]()`, for a package whose types add it to `LocalParticipant`. A second copy of the package keeps the first's. */
function defineOwnMethod(name: string, method: OwnMethod): void {
  ownMethods[name] ??= method
}

/** As `room.onPresence()`, also for a `me` returned without its room. */
function onPresence<P extends ParticipantMeta, Pub, Pres extends PresenceState>(
  me: LocalParticipant<P, Pub, Pres>,
  callback: (presence: readonly ParticipantPresence<P, Pub, Pres>[]) => void,
  options?: ListenerOptions,
): () => void {
  return backingOf(me).onPresence(callback as (presence: readonly ParticipantPresence[]) => void, options)
}

/** A package's message to `to`, which `to`'s side hands to the field `field`'s
 *  `onPrivate()`, never to the app's `listen()`. It goes through the room's send
 *  guards as any message a member sends. */
function sendPrivate(me: LocalParticipant, to: string | Sender, field: string, data: unknown): Promise<void> {
  return backingOf(me).sendPrivate(recipientId(to), field, data)
}

/** Who receives any of your `tracks`, such as the tracks of one media source: each
 *  person, and each page or server-side room with nobody to name, once. */
function watchersOf<P extends ParticipantMeta, Pub, Pres extends PresenceState>(
  me: LocalParticipant<P, Pub, Pres>,
  tracks: readonly string[],
): TracksWatchers<P, Pub, Pres> {
  return backingOf(me).watchersOf(tracks) as TracksWatchers<P, Pub, Pres>
}

/** A member's value of the field `name`: the one set, else the field's initial value. */
function fieldValue(fieldsSet: Readonly<Record<string, unknown>>, name: string): unknown {
  if (name in fieldsSet) return fieldsSet[name]
  return fields.get(name)?.initial
}

/** A field's value as Room keeps it: its own copy, frozen deeply, which nothing the
 *  package does to its value changes. */
function ownFieldValue(value: unknown): unknown {
  const owned = ownMessage(value)
  if (typeof owned !== 'object' || owned === null) return owned
  return freezeMeta(owned)
}
