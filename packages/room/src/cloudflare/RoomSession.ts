export { currentRoomSession, RoomCalls }

import {
  type BackendReceiver,
  type CloudflareMember,
  type DriverAttempt,
  currentCloudflareMember,
  viewedInvoke,
  type CallOptions,
  type Invoke,
  type MessageId,
  type TelefuncExtensionStub,
} from 'telefunc/__internal'
import type { DroppedCommit, LaneId, ReplacedCommit, RoomSubscriptionSource } from '../backend/contract.js'
import { encodeLaneKey } from '../backend/laneKey.js'
import { ROOM_BACKEND_CALLS_IN_FLIGHT_MAX, ROOM_CLOUDFLARE_EXTENSION } from '../server/common/constants.js'
import { isMessageLane } from '../server/lanes/lanes.js'
import { assert } from '../utils/assert.js'
import { decodeRelays, laneRoute, laneSlot, routeScope } from './routes.js'
import type { CommitWire, OperationWire } from './RoomAuthority.js'
import type { OperationArgs, OperationValue } from '../server/store/roomOperations.js'
import {
  ROOM_JOIN_DEADLINE_MS,
  encodeOperationCall,
  roomAuthorityStub,
  roomAuthorityTarget,
  type CloudflareRoomAuthorityStub,
} from './objects.js'

/** The session DO whose call this is; null outside one. */
function currentRoomSession(): RoomSession | null {
  const member = currentCloudflareMember()
  if (member === undefined) return null
  return new RoomSession(member)
}

/** Calls to rooms' authorities over `links`. */
class RoomCalls {
  private readonly links: CloudflareMember['links']
  private readonly bucket: string | null

  constructor({ links, bucket }: Pick<CloudflareMember, 'links' | 'bucket'>) {
    this.links = links
    this.bucket = bucket
  }

  /** Calls and commits to one room keep their order. */
  callAuthority<T>(roomId: string, invoke: Invoke<CloudflareRoomAuthorityStub, T>, options?: CallOptions): Promise<T> {
    const target = this.authorityTarget(roomId)
    const viewed = viewedInvoke(roomAuthorityStub, invoke)
    return this.links.call(target, viewed, { opensLink: true, ...options })
  }

  async commitLane(
    args: Parameters<CloudflareRoomAuthorityStub['commitLane']>,
    until?: number,
  ): Promise<CommitWire | DroppedCommit | ReplacedCommit> {
    const [commit, payload, opts] = args
    const { lane } = commit
    const { links } = this
    const target = this.authorityTarget(commit.roomId)
    const options: CallOptions = {
      bytes: payload.byteLength,
      opensLink: lane.kind !== 'control' && lane.kind !== 'inbox',
    }
    const { slot, barrier } = laneSlot(commit.inc, lane, opts)
    let id: MessageId | undefined
    if (isMessageLane(lane) && slot === undefined) {
      id = links.nextMessageId()
      options.outlastsOutage = true
      options.retryUntil = until
    }
    const invoke = (peer: TelefuncExtensionStub) => roomAuthorityStub(peer).commitLane(commit, payload, opts, id)
    if (slot === undefined) return links.call(target, invoke, { ...options, barrier })
    const outcome = await links.call(target, invoke, { ...options, slot })
    if (outcome.kind === 'dropped') return outcome
    const { answer } = outcome
    if (outcome.kind === 'sent' || answer.kind !== 'accepted') return answer
    return { kind: 'replaced', seq: answer.seq, timestamp: answer.timestamp }
  }

  protected authorityTarget(roomId: string) {
    assert(this.bucket !== null, 'A Room call from a session requires its bucket')
    return roomAuthorityTarget(roomId, this.bucket)
  }
}

/** What a session DO does with room authorities: it takes their lanes, joins with an
 *  inbox, and calls them. */
class RoomSession extends RoomCalls {
  private readonly member: CloudflareMember

  constructor(member: CloudflareMember) {
    super(member)
    this.member = member
  }

  subscribe({ roomId, inc, lane, registeredBy }: RoomSubscriptionSource, receiver: BackendReceiver): DriverAttempt {
    const scope = routeScope(inc, encodeLaneKey(lane))
    let taking: BackendReceiver
    if (lane.kind === 'presence') taking = eachRelay(receiver)
    else taking = takeOnce(lane, receiver)
    return this.connectionTo(roomId).subscribe({
      scope,
      route: laneRoute(scope),
      receiver: taking,
      takenByOperation: registeredBy === 'operation',
    })
  }

  /** Runs a join of `args` at the room's authority, whose session takes the member's
   *  `inbox` as the join applies, behind what it sent the room before; null where the join
   *  doesn't wait for an inbox of this session's. */
  async runJoinWithInbox(
    { roomId, inc, lane }: { roomId: string; inc: string; lane: LaneId },
    args: OperationArgs['join'],
    wanted: (() => boolean) | undefined,
  ): Promise<OperationWire<OperationValue['join']> | null> {
    const connection = this.connectionTo(roomId)
    const scope = routeScope(inc, encodeLaneKey(lane))
    const inbox = connection.attemptOf(scope)
    if (inbox?.takenByOperation !== true) return null
    const { call, bytes } = encodeOperationCall({ name: 'join', args })
    const join = (peer: TelefuncExtensionStub, name: string) =>
      roomAuthorityStub(peer).runJoinWithInbox(inc, call, { connection: name, scope })
    return connection.runTaking(inbox, join, {
      tookBy: (answer) => answer.kind === 'done' && answer.tookInbox === true,
      wanted: () => inbox.state() !== 'closed' && wanted?.() !== false,
      // Each join sends a delivery back. Thousands fit the byte window and delay other rooms' deliveries.
      maxInFlight: ROOM_BACKEND_CALLS_IN_FLIGHT_MAX,
      deadline: Date.now() + ROOM_JOIN_DEADLINE_MS,
      paused: true,
      opensLink: true,
      writes: true,
      bytes,
    })
  }

  private connectionTo(roomId: string) {
    return this.member.connectionTo(this.authorityTarget(roomId), ROOM_CLOUDFLARE_EXTENSION)
  }
}

/** Its receiver takes a control frame once: the room's authority hands a stored
 *  commit on again after a restart, which may have been handed on before. A control
 *  lane's frames come in its own seq order. */
function takeOnce(lane: RoomSubscriptionSource['lane'], receiver: BackendReceiver): BackendReceiver {
  if (lane.kind !== 'control') return receiver
  let last = 0
  return {
    deliver(payload, info) {
      if (info.seq <= last) return
      last = info.seq
      receiver.deliver(payload, info)
    },
  }
}

/** Its receiver takes each relay of a presence frame, which the
 *  room's authority batches per tick. */
function eachRelay(receiver: BackendReceiver): BackendReceiver {
  return {
    deliver(frame, info) {
      assert(frame instanceof Uint8Array)
      for (const relay of decodeRelays(frame)) receiver.deliver(relay, info)
    },
  }
}
