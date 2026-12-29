export { currentRoomSessionSubscriptions }

import {
  type BackendReceiver,
  type CloudflareMember,
  DriverAttempt,
  currentCloudflareMember,
  getOrCreate,
  hostLocal,
  HolderGrants,
  LEASE_CALL_DEADLINE_MS,
  LEASE_RENEW_EVERY_MS,
  TransientRetry,
  renewsAfterPause,
  viewedInvoke,
  type CallOptions,
  type Invoke,
  type LeaseOrder,
  type TelefuncExtensionStub,
} from 'telefunc/__internal'
import type {
  CheckIn,
  CheckedIn,
  DroppedCommit,
  LaneId,
  ReplacedCommit,
  RoomSubscriptionSource,
} from '../backend/contract.js'
import { encodeLaneKey } from '../backend/laneKey.js'
import { assert } from '../utils/assert.js'
import { decodeRelays, laneRoute, laneSlot, routeScope, type RouteInstallation } from './routes.js'
import type { CommitWire, OperationWire, RegisterWire, RenewWire } from './RoomAuthority.js'
import type { OperationArgs, OperationValue } from '../server/store/roomOperations.js'
import {
  encodeOperationCall,
  roomAuthorityStub,
  roomAuthorityTarget,
  type CloudflareRoomAuthorityStub,
  type OperationCall,
} from './objects.js'

const ROOM_SESSION = Symbol.for('telefunc.room.cloudflareSession')
const REGISTER_RETRY_MIN_MS = 100
const REGISTER_RETRY_MAX_MS = 5_000

/** The Room subscriptions of the session DO whose call this is, made by the first Room
 *  call made in it; null outside a session DO's call. */
function currentRoomSessionSubscriptions(): RoomSessionSubscriptions | null {
  return hostLocal(ROOM_SESSION, (host) => {
    if (host.id === null) return null
    const member = currentCloudflareMember()
    assert(member !== undefined) // a session DO's call runs in its Cloudflare session
    return new RoomSessionSubscriptions({ sessionId: host.id, member })
  })
}

/** The attempts a room's next renewal renews, once its timer fires. */
type RoomRenewal = { attempts: Set<CloudflareRoomAttempt>; timer: ReturnType<typeof setTimeout> }

type RoomSessionSubscriptionsOptions = { sessionId: string; member: CloudflareMember }

/** A session DO's Room subscriptions, and its calls to room authorities. */
class RoomSessionSubscriptions {
  private readonly grants = new HolderGrants()
  /** By room: a session's lanes of a room renew in one call, which the
   *  first of them to register times. */
  private readonly renewals = new Map<string, RoomRenewal>()
  /** Its attempts by their route's scope, each until it closes. */
  private readonly attempts = new Map<string, CloudflareRoomAttempt>()
  private readonly id: string
  private readonly member: CloudflareMember

  constructor({ sessionId, member }: RoomSessionSubscriptionsOptions) {
    this.id = sessionId
    this.member = member
  }

  /** The lane's frames reach `receiver` in the bucket named by its route or the operation
   *  carrying it. A later subscription takes over the lane, including frames committed
   *  under this one's lease. */
  subscribe({ roomId, inc, lane, registeredBy }: RoomSubscriptionSource, receiver: BackendReceiver): DriverAttempt {
    const { bucket } = this.member
    assert(bucket !== null, 'A Room subscription registers from a session that knows its bucket')
    const laneKey = encodeLaneKey(lane)
    const route = {
      roomId,
      inc,
      laneKey,
      sessionDoId: this.id,
      leaseId: crypto.randomUUID(),
      bucket,
    }
    let taking: BackendReceiver
    if (lane.kind === 'presence') taking = eachRelay(receiver)
    else taking = takeOnce(lane, receiver)
    const stopTaking = this.member.subscribeLocal(laneRoute(inc, laneKey), taking)
    const scope = routeScope(inc, laneKey)
    const attempt = new CloudflareRoomAttempt({
      owner: this,
      route,
      registeredByOperation: registeredBy === 'operation',
      stopDeliveries: () => {
        stopTaking()
        if (this.attempts.get(scope) === attempt) this.attempts.delete(scope)
      },
    })
    this.attempts.set(scope, attempt)
    if (!attempt.registeredByOperation) void attempt.register()
    return attempt
  }

  /** This session's open attempt on the lane, if any. */
  attemptOf(roomId: string, inc: string, lane: LaneId): CloudflareRoomAttempt | undefined {
    const attempt = this.attempts.get(routeScope(inc, encodeLaneKey(lane)))
    if (attempt === undefined || attempt.route.roomId !== roomId) return undefined
    return attempt
  }

  /** Runs a join of `args` at the room's authority with `attempt`'s exact route
   *  registered in the same transaction, under this session's next order there,
   *  behind what it sent the room before; `attempt`, which the join registers,
   *  is ready once that is answered registered. Obeys the room's overload
   *  pause, as a first registration does. */
  async runCarrying(
    attempt: CloudflareRoomAttempt,
    args: OperationArgs['join'],
    options: Pick<CallOptions, 'deadline' | 'wanted'>,
  ): Promise<OperationWire<OperationValue['join']>> {
    const { roomId } = attempt.route
    const callOptions = {
      ...options,
      wanted: () => attempt.state() !== 'closed' && options.wanted?.() !== false,
      paused: true,
    }
    const { call, bytes } = encodeOperationCall({ name: 'join', args })
    const wire = await this.grants.send(
      roomId,
      () => this.grantHere(roomId, callOptions),
      (order) => this.carry(attempt, call, order, { ...callOptions, bytes }),
    )
    if (wire.kind === 'done' && wire.registered === true) attempt.registered()
    return wire
  }

  /** Sends the operation that carries `attempt`'s route under `order`, and
   *  again under the same order where a sent one failed as Cloudflare says to
   *  retry (`TransientRetry`): the authority answers a copy as it answered the
   *  operation, if that came, and applies it once, so an operation whose
   *  answer was lost learns what it did. */
  private async carry(
    attempt: CloudflareRoomAttempt,
    call: OperationCall<'join'>,
    order: Promise<LeaseOrder>,
    options: CallOptions,
  ): Promise<OperationWire<OperationValue['join']> | 'regrant'> {
    const { roomId, inc } = attempt.route
    const retry = new TransientRetry()
    for (;;) {
      let sent = false
      try {
        const joinAt = this.grants.afterGrant(order, (authority: CloudflareRoomAuthorityStub, granted) => {
          sent = true
          attempt.sending()
          return authority.runJoinWithInbox(inc, call, { route: attempt.route, order: granted })
        })
        return await this.callAuthority(roomId, joinAt, options)
      } catch (error) {
        const reason = retry.reasonFor(error)
        let delay: number | null = null
        if (sent) delay = retry.delayAfter(error)
        if (delay === null) throw reason
        await new Promise((resolve) => setTimeout(resolve, delay))
      }
    }
  }

  /** Authority calls share the session's order to this room. */
  callAuthority<T>(
    roomId: string,
    invoke: Invoke<CloudflareRoomAuthorityStub, T> | Promise<Invoke<CloudflareRoomAuthorityStub, T>>,
    options?: CallOptions,
  ): Promise<T> {
    const target = this.authorityTarget(roomId)
    const viewed = viewedInvoke(roomAuthorityStub, invoke)
    return this.member.links.call(target, viewed, { opensLink: true, ...options })
  }

  async commitLane(
    args: Parameters<CloudflareRoomAuthorityStub['commitLane']>,
  ): Promise<CommitWire | DroppedCommit | ReplacedCommit> {
    const [commit, payload, opts] = args
    const { lane } = commit
    const target = this.authorityTarget(commit.roomId)
    const invoke = (peer: TelefuncExtensionStub) => roomAuthorityStub(peer).commitLane(...args)
    const options = {
      bytes: payload.byteLength,
      opensLink: lane.kind !== 'control' && lane.kind !== 'inbox',
    }
    const { slot, barrier } = laneSlot(commit.inc, lane, opts)
    if (slot === undefined) return this.member.links.call(target, invoke, { ...options, barrier })
    const outcome = await this.member.links.call(target, invoke, { ...options, slot })
    if (outcome.kind === 'dropped') return outcome
    const { answer } = outcome
    if (outcome.kind === 'sent' || answer.kind !== 'accepted') return answer
    return { kind: 'replaced', seq: answer.seq, timestamp: answer.timestamp }
  }

  private authorityTarget(roomId: string) {
    const { bucket } = this.member
    assert(bucket !== null, 'A Room call from a session requires its bucket')
    return roomAuthorityTarget(roomId, bucket)
  }

  pausedFor(roomId: string): number {
    return this.member.links.pausedFor(this.authorityTarget(roomId).name)
  }

  /** A registration or removal of a route at the room's authority, through its link, with
   *  this session's grant there and its next order. */
  writeRoute<T>(
    roomId: string,
    write: (authority: CloudflareRoomAuthorityStub, order: LeaseOrder) => Promise<T | 'regrant'>,
    options: CallOptions,
  ): Promise<T> {
    return this.grants.send(
      roomId,
      () => this.grantHere(roomId, options),
      (order) => this.callAuthority(roomId, this.grants.afterGrant(order, write), options),
    )
  }

  /** A grant for this session's writes of routes at the room's authority. */
  private grantHere(roomId: string, options: CallOptions): Promise<number> {
    return this.callAuthority(roomId, (authority) => authority.grantHolder(this.id), options)
  }

  /** Removes `route` at its room's authority, as many times as it takes, whoever waits for it. */
  removeRoute(route: RouteInstallation): Promise<void> {
    const remove = (deadline: number) =>
      this.writeRoute(route.roomId, (authority, order) => authority.unsubscribeRoute(route, order), {
        deadline,
        paused: true,
      })
    return this.grants.removeUntilDone(remove, () => this.pausedFor(route.roomId))
  }

  renewWithRoom(attempt: CloudflareRoomAttempt): void {
    const { roomId } = attempt.route
    const renewal = getOrCreate(this.renewals, roomId, () => ({
      attempts: new Set<CloudflareRoomAttempt>(),
      timer: setTimeout(() => void this.renewRoutes(roomId), LEASE_RENEW_EVERY_MS),
    }))
    renewal.attempts.add(attempt)
  }

  /** `attempts`' renewal, which the room's overload pause kept from being sent, goes once
   *  the pause ends, with whatever else of the room is due by then. */
  private renewAfterPause(roomId: string, attempts: CloudflareRoomAttempt[]): void {
    const renewal = this.renewals.get(roomId)
    if (renewal !== undefined) clearTimeout(renewal.timer)
    const next = {
      attempts: renewal?.attempts ?? new Set<CloudflareRoomAttempt>(),
      timer: setTimeout(() => void this.renewRoutes(roomId), this.pausedFor(roomId)),
    }
    for (const attempt of attempts) next.attempts.add(attempt)
    this.renewals.set(roomId, next)
  }

  stopRenewing(attempt: CloudflareRoomAttempt): void {
    const { roomId } = attempt.route
    const renewal = this.renewals.get(roomId)
    if (renewal === undefined || !renewal.attempts.delete(attempt) || renewal.attempts.size > 0) {
      return
    }
    clearTimeout(renewal.timer)
    this.renewals.delete(roomId)
  }

  /** This session's server checks in with a room, which renews its routes there too. */
  async checkIn(roomId: string, inc: string, request: CheckIn): Promise<CheckedIn> {
    const { checked } = await this.renewing(roomId, (routes, options) =>
      this.callAuthority(roomId, (authority) => authority.checkIn(inc, request, routes), {
        ...options,
        opensLink: false,
      }),
    )
    return checked
  }

  /** The routes of a room this session's server didn't check in with meanwhile. */
  private async renewRoutes(roomId: string): Promise<void> {
    const renewing = this.renewing(roomId, async (routes, options) => ({
      renewals: await this.callAuthority(roomId, (authority) => authority.renewRoutes(routes), options),
    }))
    await renewing.catch(() => {}) // told to each of its attempts
  }

  /** Renews the room's routes by the call `send` makes, and returns its answer. */
  private async renewing<Answer extends { renewals: RenewWire[] }>(
    roomId: string,
    send: (routes: RouteInstallation[], options: CallOptions) => Promise<Answer>,
  ): Promise<Answer> {
    const renewal = this.renewals.get(roomId)
    clearTimeout(renewal?.timer)
    this.renewals.delete(roomId)
    const attempts = [...(renewal?.attempts ?? [])]
    const sentAt = Date.now()
    const options = { deadline: sentAt + LEASE_RENEW_EVERY_MS, paused: true }
    let answer: Answer
    try {
      answer = await send(
        attempts.map((attempt) => attempt.route),
        options,
      )
    } catch (error) {
      const again: CloudflareRoomAttempt[] = []
      const lost: CloudflareRoomAttempt[] = []
      for (const attempt of attempts) {
        if (attempt.state() === 'closed') continue
        if (attempt.renewsAfterPause(error)) again.push(attempt)
        else lost.push(attempt)
      }
      for (const attempt of lost) attempt.lose(error)
      if (again.length > 0) this.renewAfterPause(roomId, again)
      throw error
    }
    const { renewals } = answer
    // The room counts a renewal it renewed as this session's activity, which keeps its grant there.
    if (renewals.includes('renewed')) this.grants.counted(roomId, sentAt)
    // The authority answers each route in turn.
    attempts.forEach((attempt, index) => {
      const result = renewals[index]
      assert(result !== undefined)
      attempt.onRenewal(result, sentAt)
    })
    return answer
  }
}

type CloudflareRoomAttemptOptions = {
  owner: RoomSessionSubscriptions
  route: RouteInstallation
  /** Whether the operation that carries its route (a member's join)
   *  registers it first, instead of itself. */
  registeredByOperation: boolean
  /** Stops the lane's frames reaching its receiver. */
  stopDeliveries: () => void
}

/** Ready once the authority has durably registered this attempt's exact route: a member's
 *  join registers its inbox's in its own write, as a join committed after a registration
 *  that failed would let a private message reach no route. Its first registration of its
 *  own that fails is made again only as Cloudflare says to (`TransientRetry`), and
 *  otherwise closes it with the error. Once registered, a failed call to the authority,
 *  or a lapsed route, holds it back until its route is registered again. */
class CloudflareRoomAttempt extends DriverAttempt {
  readonly route: RouteInstallation
  readonly registeredByOperation: boolean
  private readonly owner: RoomSessionSubscriptions
  private readonly stopDeliveries: () => void
  private retry: ReturnType<typeof setTimeout> | null = null
  private retryDelay = REGISTER_RETRY_MIN_MS
  /** When the last write of its route went out, by this session's clock; null before the
   *  first. One that went out removes it should it close. */
  private sentAt: number | null = null
  /** How its first registration is made again, until its route was registered. */
  private firstRegistration: TransientRetry | null = new TransientRetry()
  /** When the write the authority last confirmed its route by went out, by this session's
   *  clock: the authority's lease runs from no earlier. */
  private confirmedAt = 0

  constructor({ owner, route, registeredByOperation, stopDeliveries }: CloudflareRoomAttemptOptions) {
    super()
    this.owner = owner
    this.route = route
    this.registeredByOperation = registeredByOperation
    this.stopDeliveries = stopDeliveries
  }

  async register(): Promise<void> {
    let registration: RegisterWire
    try {
      registration = await this.sendRegistration()
    } catch (error) {
      if (this.firstRegistration === null) return this.lose(error)
      return this.failFirst(this.firstRegistration, error)
    }
    // Unsubscribed while it registered: its release already went out.
    if (this.state() === 'closed') return
    if (registration === 'dropped') return this.end()
    // A write of this session's on the lane, sent later, came first: registered again, behind it.
    if (registration === 'stale') {
      return this.lose(new Error(`Cloudflare route '${this.route.laneKey}' was overtaken`))
    }
    this.registered()
  }

  /** A write of its route goes out. */
  sending(): void {
    this.sentAt = Date.now()
  }

  /** The authority registered its route, by the write of it that went out last: its own
   *  registration, or the operation that carried it (a member's join). */
  registered(): void {
    if (this.state() === 'closed') return
    assert(this.sentAt !== null)
    this.firstRegistration = null
    this.retryDelay = REGISTER_RETRY_MIN_MS
    this.confirmedAt = this.sentAt
    this.transition('ready')
    this.owner.renewWithRoom(this)
  }

  async unsubscribe(): Promise<void> {
    const removal = this.remove()
    this.transition('closed')
    await removal
  }

  private remove(): Promise<void> | undefined {
    let removal: Promise<void> | undefined
    if (this.sentAt !== null) removal = this.owner.removeRoute(this.route)
    this.stop()
    return removal
  }

  onRenewal(renewal: RenewWire, sentAt: number): void {
    if (this.state() === 'closed') return
    if (renewal === 'renewed') {
      this.confirmedAt = sentAt
      return this.owner.renewWithRoom(this)
    }
    // A route that went with its dropped incarnation ends on purpose; a
    // lapsed one is registered again.
    if (renewal === 'dropped') this.end()
    else this.lose(new Error(`Cloudflare route '${this.route.laneKey}' lapsed`))
  }

  /** Whether its renewal, which failed with `error`, is made again once
   *  its room's overload pause ends. */
  renewsAfterPause(error: unknown): boolean {
    return renewsAfterPause(error, this.confirmedAt)
  }

  /** What is committed until its route is registered again may miss it: lost if it was
   *  ready, then registered again after a wait that doubles while the authority fails,
   *  and lasts its overload's pause at least. The first failure of a run is reported. */
  lose(error: unknown): void {
    if (this.state() === 'closed') return
    this.owner.stopRenewing(this)
    if (this.state() === 'ready') this.transition('lost')
    if (this.retryDelay === REGISTER_RETRY_MIN_MS) console.error(error)
    this.registerAfter(Math.max(this.retryDelay, this.owner.pausedFor(this.route.roomId)))
    this.retryDelay = Math.min(this.retryDelay * 2, REGISTER_RETRY_MAX_MS)
  }

  /** Its first registration failed: made again after a wait where Cloudflare says to,
   *  else closed with `error`, or the overload that kept it from being sent, which core
   *  reports; a registration that may have been stored is removed. */
  private failFirst(retry: TransientRetry, error: unknown): void {
    if (this.state() === 'closed') return
    const reason = retry.reasonFor(error)
    const delay = retry.delayAfter(error)
    if (delay === null) {
      void this.remove()
      return this.transition('closed', reason)
    }
    this.registerAfter(delay)
  }

  private registerAfter(delay: number): void {
    this.retry = setTimeout(() => {
      this.retry = null
      void this.register()
    }, delay)
  }

  /** Its incarnation is no longer open: closed on purpose, with no reason. */
  private end(): void {
    this.stop()
    this.transition('closed')
  }

  private stop(): void {
    if (this.retry !== null) clearTimeout(this.retry)
    this.retry = null
    this.owner.stopRenewing(this)
    this.stopDeliveries()
  }

  /** Sent behind what this session sent the room before, with the grant it
   *  may ask for first, while it is wanted and in its time: a first
   *  registration's is its retries' window. */
  private sendRegistration(): Promise<Exclude<RegisterWire, 'regrant'>> {
    const first = this.firstRegistration
    let deadline: number
    if (first === null) deadline = Date.now() + LEASE_CALL_DEADLINE_MS
    else deadline = first.deadline
    const options = { wanted: () => this.state() !== 'closed', deadline, paused: true }
    return this.owner.writeRoute(
      this.route.roomId,
      (authority, order) => {
        this.sending()
        if (first === null) return authority.registerRoute(this.route, order)
        return first.attempt(() => authority.registerRoute(this.route, order))
      },
      options,
    )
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
