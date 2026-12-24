export { RoomParticipantStub }

import { assertIsNotBrowser } from '../utils/assertIsNotBrowser.js'
import {
  ProtocolViolationError,
  markHandled,
  type BroadcastEndOwner,
  type ChannelPublishAck,
  type PublishBody,
  type ServerBroadcastEnd,
  Tick,
} from 'telefunc/__internal'
import type { ShieldValidator } from 'telefunc'
import type { RoomHandle } from './RoomHandle.js'
import type { FramedPublish } from './RoomWrites.js'
import type { ServerLocalParticipant } from './ServerLocalParticipant.js'
import {
  decodeParticipantFrame,
  decodeParticipantRequest,
  decodeParticipantWantParts,
  decodeRoomDeclaration,
  isRoomRequest,
  pageFrameMessage,
} from './requests.js'
import type { TrackKey } from '../shared/binary.js'
import { DM_FAILURE, participantLeftError } from '../shared/errors.js'
import {
  leaveCauseToWire,
  dmNotice,
  watchStates,
  type DemandChange,
  type ReliableStubNotice,
  type MemberWants,
  type ParticipantStubRequest,
  type InboxMessage,
  type MemberSnapshot,
  type PresenceEntry,
  type RoomResult,
} from '../shared/protocol.js'
import { PRESENCE_STREAM, presenceBody, unorderedEventBody } from './common/publishBodies.js'
import { reportRoomError } from './common/reportRoomError.js'
import {
  PendingDmReplies,
  admitsPresence,
  assertPublishShield,
  closeAfterReconnectWindow,
  receiveFromPage,
  roomResult,
  type StubEndpoint,
} from './pageRequests.js'
import { assert } from '../utils/assert.js'
assertIsNotBrowser()

type RoomParticipantStubOptions = StubEndpoint & {
  /** The room its participant's requests go to. */
  room: RoomHandle
  participant: ServerLocalParticipant
}

/** One client's hold on a server participant: its requests act as that participant, whose
 *  inbox, demand, meta and leave flow back to the client, with the presence of the people
 *  receiving its tracks that the client wants. */
class RoomParticipantStub implements BroadcastEndOwner {
  /** Its channel to its client. */
  private readonly end: ServerBroadcastEnd
  private readonly room: RoomHandle
  private readonly participant: ServerLocalParticipant
  private readonly publishShield: ShieldValidator | undefined
  private readonly presenceShield: ShieldValidator | undefined
  private readonly dmReplies = new PendingDmReplies()
  private readonly presenceTick = new Tick(() => this.flushPresence())
  /** Highest client presence `seq` received from the holding page, stamped
   *  on server notices as `after`. */
  private acceptedPresenceSeq = 0
  /** Whether the latest presence came from server code rather than the holding
   *  page, so a reconnect re-syncs it. */
  private serverOriginatedPresence = false
  private presenceWants: MemberWants | null = null
  /** Settles once its client was sent the roster. */
  private rosterFollowed: Promise<void> | null = null
  /** Whether its participant left, which its page then holds no more. */
  private left = false

  constructor({ room, participant, end, publishShield, presenceShield }: RoomParticipantStubOptions) {
    this.room = room
    this.participant = participant
    this.publishShield = publishShield
    this.presenceShield = presenceShield
    this.end = end
    end.setOwner(this)
    end.listen((message) => receiveFromPage(end, () => this.receive(message)))
    this.mirrorParticipant()
  }

  /** Its client publishes text as a `req-publish` request. */
  _onPagePublish(): Promise<RoomResult> {
    return receiveFromPage(this.end, () => {
      throw new ProtocolViolationError('text publish on a Room participant stub')
    })
  }

  _onPagePublishBinary(framed: Uint8Array): Promise<RoomResult> {
    return receiveFromPage(this.end, () => {
      const frame = decodeParticipantFrame(framed, this.participant.id)
      return roomResult(this.publishFrame({ frame, framed, message: pageFrameMessage(frame) }))
    })
  }

  private async publishFrame(publish: FramedPublish): Promise<ChannelPublishAck> {
    if (publish.frame.text) assertPublishShield(this.publishShield, publish.message)
    this.assertActive()
    return await this.room.writes.publishBinaryFrame(publish)
  }

  /** Whose presence its client wants, of the people its roster names: everyone's follows the roster. */
  _onPageWantParts(parts: unknown): void {
    this.presenceWants = decodeParticipantWantParts(parts)
    if (this.presenceWants?.all) void this.followRoster().then(() => this.applyPresenceWants())
    else this.applyPresenceWants()
  }

  private applyPresenceWants(): void {
    if (!this.end.isClosed) this.room.replica.presenceWanted(this, this.presenceWants)
  }

  _onPageAttach(): void {
    const participant = this.participant
    this.notify({ __r: 'p-meta', id: participant.id, ...participant._acceptedMeta })
    if (participant._watches.size > 0) void this.followRoster()
    this.notify({ __r: 'demand-state', tracks: watchStates(participant._watches) })
    if (this.serverOriginatedPresence) this.presenceChanged()
    this.room.replica.presenceExchange.attached(this)
  }

  /** A request, sent with an ack, answers with its result; a declaration, sent
   *  without one, applies at once. */
  private receive(message: unknown): Promise<RoomResult> | undefined {
    if (isRoomRequest(message)) {
      return roomResult(this.handleRequest(decodeParticipantRequest(message)))
    }
    const declaration = decodeRoomDeclaration(message)
    if (declaration.__r === 'presence') this.takePresence(declaration.entries, declaration.seq)
    else this.dmReplies.settle(declaration)
    return undefined
  }

  /** Its participant's presence, as a room stub takes its members': a
   *  hidden participant has none. */
  private takePresence(entries: PresenceEntry[], seq: number | undefined): void {
    const { id } = this.participant
    if (this.left || this.room.model.memberHidden(id) !== false) return
    for (const [member, presence] of entries) {
      if (member !== id) continue
      if (seq !== undefined && seq > this.acceptedPresenceSeq) this.acceptedPresenceSeq = seq
      if (!admitsPresence(this.presenceShield, presence)) continue
      this.serverOriginatedPresence = false
      this.presenceTick.stop()
      this.participant._acceptPresence(presence)
      this.room.replica.presenceExchange.set(id, presence)
    }
  }

  /** Performed as its participant, and not copied: what it decoded from the wire is its own. */
  private async handleRequest(req: ParticipantStubRequest): Promise<unknown> {
    const { id } = this.participant
    switch (req.__r) {
      case 'req-publish':
        assertPublishShield(this.publishShield, req.data)
        this.assertActive()
        return await this.room.writes.publishText(id, req.data, req.retain)
      case 'req-leave':
        if (!this.left) await this.room.request(id, req)
        return undefined
      default:
        this.assertActive()
        return await this.room.request(id, req)
    }
  }

  private assertActive(): void {
    if (this.left) throw participantLeftError()
  }

  private mirrorParticipant(): void {
    const participant = this.participant
    const unlistenMeta = participant._onMeta({
      accepted: (accepted) => this.notify({ __r: 'p-meta', id: participant.id, ...accepted }),
      rewound: () => this.notify({ __r: 'rewound' }),
    })

    const unlistenLeave = participant.onLeave((cause) => {
      this.left = true
      this.presenceTick.stop()
      this.room.replica.pageEndChanged(this, participant.id)
      this.notify({ __r: 'left', ...leaveCauseToWire(cause) })
      closeAfterReconnectWindow(this.end)
    })

    this.end.onDisconnect(() => this.room.setMemberConnected(participant.id, false))
    this.end.onReconnect(() => this.room.setMemberConnected(participant.id, true))
    this.end.onClose(() => {
      this.presenceTick.stop()
      this.room.replica.leavePage(this)
      this.room.replica.unfollowRoster(this)
      this.room.replica.presenceWanted(this, null)
      unlistenMeta()
      unlistenLeave()
      this.dmReplies.drop()
      if (!this.left) void this.room.removeDepartedMember(participant.id)
    })
  }

  /** Who receives one of its participant's tracks changed. */
  demandChanged(track: TrackKey, change: DemandChange): void {
    void this.followRoster()
    this.notify({ __r: 'demand', track, ...change })
  }

  /** Server code changed this participant's presence: coalesce at the presence
   *  interval and mirror to the holder. */
  presenceChanged(): void {
    if (this.left) return
    this.serverOriginatedPresence = true
    this.presenceTick.due()
  }

  private flushPresence(): void {
    if (this.left) return
    this.relayEventBody(
      presenceBody({
        __r: 'p-presence',
        presence: this.participant._presenceSerialized,
        after: this.acceptedPresenceSeq,
      }),
    )
  }

  /** Its client names the room's people from its roster from now on. */
  private async followRoster(): Promise<void> {
    if (this.end.isClosed) return
    this.rosterFollowed ??= this.room.replica.followRoster(this).catch(reportRoomError)
    await this.rosterFollowed
  }

  /** Its participant, who is at its page until it leaves. */
  heldMembers(): string[] {
    if (this.left) return []
    return [this.participant.id]
  }

  selfSuppressed(): string[] {
    if (this.left || this.participant.selfDelivery) return []
    return [this.participant.id]
  }

  holds(member: string): boolean {
    return !this.left && member === this.participant.id
  }

  suppresses(member: string): boolean {
    return this.holds(member) && !this.participant.selfDelivery
  }

  /** Its participant's inbox forwards here. */
  deliver(msg: InboxMessage): void {
    this.notify(dmNotice(msg))
  }

  /** A closed stub's client left with the participant; a closing stub's close waits
   *  for the replies to DMs it forwarded. */
  async deliverAck(msg: InboxMessage): Promise<RoomResult> {
    if (this.end.isClosed) return DM_FAILURE.left
    assert(msg.ackId !== undefined)
    const reply = this.dmReplies.await(msg.ackId)
    this.notify(dmNotice(msg))
    return (await this.end.trackAck(reply)) ?? DM_FAILURE.left
  }

  /** Its close waits for the reply's commit, as a room stub's does (`awaitDmReply`). */
  trackReply(replied: Promise<void>): void {
    if (!this.end.isClosed) void markHandled(this.end.trackAck(replied))
  }

  /** A closed stub's client gets nothing: a body sent after an overflow
   *  ended it would arrive after a gap. */
  relayEventBody(body: PublishBody): void {
    if (!this.end.isClosed) this.end.deliver(body)
  }

  /** Its client was handed no hidden member. */
  rosterMembers(_part: MemberSnapshot[], visible: MemberSnapshot[]): MemberSnapshot[] {
    return visible
  }

  /** `RosterClient`: a standalone holder asks only about watchers it already
   *  knows, so it waits for no roster. */
  rosterSettled(): void {}

  /** `BroadcastEndOwner`: no presence body waits for its client any more. */
  _onLossyDrained(stream: string): void {
    if (stream === PRESENCE_STREAM) this.room.replica.presenceExchange.caughtUp(this)
  }

  /** Whether its client takes a presence body now: it is attached and took the last
   *  one. A standalone holder asks only about watchers it already knows, so it never
   *  waits for the rest of the roster. */
  takesPresence(): boolean {
    return this.end.isAttached && !this.end.holdsLossy(PRESENCE_STREAM)
  }

  /** Its client shows its own participant's presence from its notices. */
  holdsOnPage(member: string): boolean {
    return this.holds(member)
  }

  relayControl(body: PublishBody, hiddenMember: string | null): void {
    if (hiddenMember === null) this.relayEventBody(body)
  }

  private notify(notice: ReliableStubNotice): void {
    this.relayEventBody(unorderedEventBody(notice))
  }
}
