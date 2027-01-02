export { PendingDmReplies, roomResult, receiveFromPage, readPagePresence, closeAfterReconnectWindow }
export type { StubEndpoint }

import { stringify } from '@brillout/json-serializer/stringify'
import { assertIsNotBrowser } from '../utils/assertIsNotBrowser.js'
import { ROOM_DM_ACK_TIMEOUT_MS } from './common/constants.js'
import { ProtocolViolationError, parsePeerText, reconnectWindow, type ServerBroadcastEnd } from 'telefunc/__internal'
import { isShieldValidationError, type ValueShield } from 'telefunc'
import type { RoomChecks } from './RoomChecks.js'
import { reportRoomError } from './common/reportRoomError.js'
import { assertPresenceFits } from '../shared/ParticipantBase.js'
import { isRecord } from '../shared/arguments.js'
import { DM_FAILURE, ROOM_BUG_MESSAGE, toRoomFailure } from '../shared/errors.js'
import type { RoomFailure, RoomResult, RoomStubRequest } from '../shared/protocol.js'
import { RuleAbort } from './PageRules.js'
import type { RoomStub } from './RoomStub.js'
import type { RoomParticipantStub } from './RoomParticipantStub.js'
assertIsNotBrowser()

/** A stub's channel to its page, and what checks what the page sends on it. */
type StubEndpoint = {
  end: ServerBroadcastEnd
  /** By the names of `RoomShield` */
  shield: ValueShield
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
    if (isShieldValidationError(err)) throw err
    if (err instanceof RuleAbort) throw err.error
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

/** The presence a page sent for its member `id`, `null` for none. */
type PagePresence = {
  stub: RoomStub | RoomParticipantStub
  id: string
  presence: string | null
  checks: RoomChecks
}

function readPagePresence({ stub, id, presence, checks }: PagePresence): string | null | undefined {
  if (presence === null) return null
  const state = parsePeerText(presence)
  if (!isRecord(state)) throw new ProtocolViolationError('malformed Room presence')
  const checked = checks.presence(state)
  if (!checked || !stub.allowsPresence(id, checked)) return undefined
  if (checked === state) return presence
  const serialized = stringify(checked)
  assertPresenceFits(serialized)
  return serialized
}
