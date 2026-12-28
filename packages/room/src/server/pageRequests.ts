export {
  PendingDmReplies,
  roomResult,
  receiveFromPage,
  assertShield,
  assertMetaShields,
  admitsPresence,
  closeAfterReconnectWindow,
}
export type { StubEndpoint }

import { assertIsNotBrowser } from '../utils/assertIsNotBrowser.js'
import { ROOM_DM_ACK_TIMEOUT_MS } from './common/constants.js'
import { ProtocolViolationError, parsePeerText, reconnectWindow, type ServerBroadcastEnd } from 'telefunc/__internal'
import { ShieldValidationError, type ShieldValidator, type ShieldValidators } from 'telefunc'
import { reportRoomError } from './common/reportRoomError.js'
import { isRecord } from '../shared/arguments.js'
import { DM_FAILURE, ROOM_BUG_MESSAGE, toRoomFailure } from '../shared/errors.js'
import type { ParticipantMeta } from '../types.js'
import type { RoomFailure, RoomResult, RoomStubRequest } from '../shared/protocol.js'
import type { RoomWrites } from './RoomWrites.js'
assertIsNotBrowser()

/** A stub's channel to its page, and the shields of what the page sends on it. */
type StubEndpoint = {
  end: ServerBroadcastEnd
  /** By the names `RoomShield` gives them. */
  validators: ShieldValidators
}

type DmReply = Extract<RoomStubRequest, { __r: 'dm-reply' }>

/** A stub's ack DMs awaiting their `dm-reply`: null at the next `await()` once
 *  its sender timed out; on `drop()`, as its page went away, that the recipient
 *  went away after it got the message. */
class PendingDmReplies {
  private readonly pending = new Map<
    string,
    {
      expiresAt: number
      resolve: (reply: RoomResult | null) => void
    }
  >()

  /** Drops the replies whose sender already timed out. */
  await(ackId: string): Promise<RoomResult | null> {
    const now = performance.now()
    for (const [id, entry] of this.pending) {
      if (entry.expiresAt > now) {
        break
      } // constant offset ⇒ insertion order is deadline order; the rest are younger
      this.pending.delete(id)
      entry.resolve(null)
    }
    return new Promise((resolve) =>
      this.pending.set(ackId, {
        expiresAt: now + ROOM_DM_ACK_TIMEOUT_MS,
        resolve,
      }),
    )
  }

  /** A page's `dm-reply`, which it sends without an ack. */
  settle({ ackId, reply }: DmReply): void {
    const entry = this.pending.get(ackId)
    // The sender drops a reply after its timeout.
    if (entry === undefined) return
    this.pending.delete(ackId)
    entry.resolve(reply)
  }

  drop(): void {
    for (const entry of this.pending.values()) entry.resolve(DM_FAILURE.wentAway)
    this.pending.clear()
  }
}

async function roomResult(work: Promise<unknown>): Promise<RoomResult> {
  try {
    return { ok: true, value: await work }
  } catch (err) {
    return toRoomFailure(err, reportRoomError, ROOM_BUG_MESSAGE)
  }
}

/** Runs a stub's handling of what its page sent: a malformed message ends the
 *  page's wire and fails its request. */
function receiveFromPage<T>(end: ServerBroadcastEnd, handle: () => T): T | Promise<RoomFailure> {
  try {
    return handle()
  } catch (err) {
    if (!(err instanceof ProtocolViolationError)) throw err
    end.terminateWire()
    return Promise.resolve({ ok: false, kind: 'error', code: 'MALFORMED', message: err.message })
  }
}

/** Closes a page's channel once the page could no longer come back to it: a page back
 *  meanwhile still gets what was sent last. */
function closeAfterReconnectWindow(end: ServerBroadcastEnd): void {
  void end.close({ timeout: reconnectWindow() }).catch(() => {})
}

/** Refuses a value of a page that doesn't fit the room's type. */
function assertShield(validate: ShieldValidator | undefined, value: unknown): void {
  if (!validate) return
  const result = validate(value)
  if (result !== true) throw new ShieldValidationError(result)
}

type PageMeta = { validators: ShieldValidators | undefined; sent: ParticipantMeta; meta: ParticipantMeta }

/** Refuses what a page sent of its meta, or the `meta` it would then have, where it doesn't fit the room's type. */
function assertMetaShields({ validators, sent, meta }: PageMeta): void {
  assertShield(validators?.get('sentMeta'), sent)
  assertShield(validators?.get('meta'), meta)
}

/** The presence a page sent for its member `id`, `null` for none. */
type PagePresence = { writes: RoomWrites; id: string; presence: string | null; shield: ShieldValidator | undefined }

/** Whether the presence shield and then the app's rule admit a page's presence; one no
 *  client library sends ends the page's wire. */
function admitsPresence({ writes, id, presence, shield }: PagePresence): boolean {
  if (presence === null) return true
  const state = parsePeerText(presence)
  if (!isRecord(state)) throw new ProtocolViolationError('malformed Room presence')
  if (shield !== undefined && shield(state) !== true) return false
  return writes.allowsPresence(id, state)
}
