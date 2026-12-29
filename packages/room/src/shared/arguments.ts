export {
  assertKnownOptions,
  assertPublishOptions,
  isRecord,
  ownDelivered,
  ownDeliveredCause,
  ownMessage,
  ownMetadata,
  ownLeaveCause,
  normalizeJoinOptions,
  assertParticipantIdentity,
  removedCause,
  REPLACED,
  unknownLeaveCause,
  senderSnapshot,
  ownMetaArgument,
  ownParticipantRef,
  recipientId,
}
export type { NormalizedJoinOptions, OwnedParticipantRef }

import { parse } from '@brillout/json-serializer/parse'
import { isObject } from 'telefunc/__internal'
import { stringify } from '@brillout/json-serializer/stringify'
import { assertUsage } from '../utils/assert.js'
import { freezeMeta } from './freezeMeta.js'
import type {
  JoinOptions,
  LeaveCause,
  ParticipantMeta,
  PublishOptions,
  RoomMeta,
  Sender,
  Unique,
  UniqueJoinOptions,
} from '../types.js'
import { assert } from '../utils/assert.js'

function assertPublishOptions(options: PublishOptions | undefined): void {
  assertKnownOptions(options, ['track', 'lossy', 'retain'], 'publish()')
  for (const name of ['retain', 'lossy'] as const) {
    assertUsage(
      options?.[name] === undefined || typeof options[name] === 'boolean',
      `publish() options.${name} should be a boolean`,
    )
  }
  assertUsage(
    options?.lossy !== true || options.track !== undefined,
    "publish() options.lossy: true needs options.track: a message on no track reaches everyone, in the room's order",
  )
}

function isRecord(value: unknown): value is Record<string, unknown> {
  if (!isObject(value) || Array.isArray(value)) return false
  const prototype = Object.getPrototypeOf(value)
  // This realm's plain objects first; one from another realm has its own `Object.prototype`.
  if (prototype === Object.prototype || prototype === null) return true
  return Object.getPrototypeOf(prototype) === null && prototype.constructor?.name === 'Object'
}
/** A value as it is now, detached from the caller's object: what its receivers decode. */
function ownMessage(value: unknown): unknown {
  return parse(stringify(value))
}
/** A delivered value of the listener's own, which it may write into or
 *  transfer without touching another's. */
function ownDelivered<T>(value: T): T {
  if (typeof value !== 'object' || value === null) return value
  if (value instanceof Uint8Array) return new Uint8Array(value) as T
  return ownMessage(value) as T
}
/** Take ownership of metadata at a state boundary and expose only the owned value, frozen. */
function ownMetadata(meta: RoomMeta | ParticipantMeta): Record<string, unknown> {
  const owned = ownMessage(meta)
  // A record decodes as a record.
  assert(isRecord(owned))
  return freezeMeta(owned)
}
function ownLeaveCause(cause: LeaveCause): LeaveCause {
  return Object.freeze({ ...cause })
}
/** A detached snapshot of a member, for rules and for senders a view doesn't know. */
function senderSnapshot(id: string, meta: ParticipantMeta, identity: string | null): Sender {
  return Object.freeze({ id, meta: freezeMeta(meta), identity })
}
/** The cause of a leave a view didn't follow, once nothing records it. */
function unknownLeaveCause(): LeaveCause {
  return ownLeaveCause({ type: 'unknown' })
}
function removedCause(reason: unknown): LeaveCause {
  if (reason === undefined) return ownLeaveCause({ type: 'removed' })
  return ownLeaveCause({ type: 'removed', reason })
}
/** How a member leaves whose place a join with `unique: 'replace'` took. */
const REPLACED = removedCause('replaced')
/** A leave's or close's cause of the listener's own, as `ownDelivered` gives it a value. */
function ownDeliveredCause(cause: LeaveCause): LeaveCause {
  if (cause.type !== 'removed' || cause.reason === undefined) return cause
  return removedCause(ownDelivered(cause.reason))
}
/** Validate and own a `setMeta()`/`updateMeta()` argument. */
function ownMetaArgument(value: ParticipantMeta, what: string): ParticipantMeta {
  assertUsage(isRecord(value), `${what} should be an object`)
  return ownMetadata(value)
}
function recipientId(to: string | Sender): string {
  let id: unknown = to
  if (typeof to === 'object' && to !== null) id = to.id
  assertUsage(typeof id === 'string', 'send() recipient should be a participant or its id')
  return id
}

function assertParticipantIdentity(identity: unknown, where: string): asserts identity is string {
  assertUsage(
    typeof identity === 'string' && identity.length > 0 && identity.isWellFormed(),
    `${where} should be a non-empty well-formed string`,
  )
}
/** An option the call doesn't have, a misspelled one included, would
 *  otherwise be ignored silently. */
function assertKnownOptions(options: object | null | undefined, known: readonly string[], what: string): void {
  for (const key of Object.keys(options ?? {})) {
    assertUsage(known.includes(key), `Unknown ${what} option: ${key}`)
  }
}
type NormalizedJoinOptions = {
  meta: ParticipantMeta
  selfDelivery: boolean
  identity: string | null
  hidden: boolean
  unique: Unique | null
}
/** Validates `join(options)` and resolves each option's default. */
function normalizeJoinOptions(options: JoinOptions | UniqueJoinOptions | undefined): NormalizedJoinOptions {
  assertUsage(options === undefined || isRecord(options), 'join() options should be an object')
  assertKnownOptions(options, ['meta', 'selfDelivery', 'identity', 'hidden', 'unique'], 'join()')
  const meta = options?.meta ?? {}
  assertUsage(isRecord(meta), 'join() options.meta should be an object')
  assertUsage(
    options?.selfDelivery === undefined || typeof options.selfDelivery === 'boolean',
    'join() options.selfDelivery should be a boolean',
  )
  if (options?.identity !== undefined) {
    assertParticipantIdentity(options.identity, 'join() options.identity')
  }
  assertUsage(
    options?.hidden === undefined || typeof options.hidden === 'boolean',
    'join() options.hidden should be a boolean',
  )
  assertUsage(
    options?.unique === undefined || options.unique === 'reject' || options.unique === 'replace',
    "join() options.unique should be 'reject' or 'replace'",
  )
  assertUsage(
    options?.unique === undefined || options.identity !== undefined,
    'join() options.unique needs options.identity',
  )
  return {
    meta: ownMetadata(meta),
    selfDelivery: options?.selfDelivery !== false,
    identity: options?.identity ?? null,
    hidden: options?.hidden ?? false,
    unique: options?.unique ?? null,
  }
}

type OwnedParticipantRef = { kind: 'id'; id: string } | { kind: 'identity'; identity: string }
function ownParticipantRef(target: unknown): OwnedParticipantRef {
  assertUsage(isObject(target), 'The participant ref should be { id } or { identity }')
  if (Object.hasOwn(target, 'id')) {
    const { id } = target
    assertUsage(typeof id === 'string' && id.length > 0, 'The participant { id } should be a non-empty string')
    return { kind: 'id', id }
  }
  const { identity } = target
  assertParticipantIdentity(identity, 'The participant ref { identity }')
  return { kind: 'identity', identity }
}
