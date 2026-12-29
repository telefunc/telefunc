export { LoneMember }

import { Tick } from 'telefunc/__internal'
import type { ChannelPublishAck, ClientBroadcast } from 'telefunc/__internal'
import {
  inboxMessageFromWire,
  leaveCauseFromWire,
  type MemberRequest,
  type ParticipantStubMetadata,
  type ParticipantStubNotice,
  type ParticipantStubRequest,
  type ParticipantStubWantParts,
  type PresenceDeclaration,
} from '../shared/protocol.js'
import { HIDDEN_PRESENCE_MESSAGE } from '../shared/errors.js'
import { RoomState, type RoomStateOwner, type WantChange } from '../shared/RoomState.js'
import { RoomRemotes } from '../shared/RoomView.js'
import { ClientParticipant, reportClientCallbackError, type PageLink } from './ClientParticipant.js'
import { deliverDm, request, sendFrame } from './stubChannel.js'
import { RoomMirror } from './RoomMirror.js'
import { PresenceWant } from './PresenceWant.js'
import { heldPresenceChanged, holdMember, ownMember, roomsOf } from './page.js'
import { assertUsage } from '../utils/assert.js'
import type { LeaveCause, Sender } from '../types.js'

/** A participant stub's channel: it relays the stub's notices, and takes no
 *  text publish (one goes as a request). */
type LoneMemberChannel = ClientBroadcast<ParticipantStubNotice, never>
type LoneMemberOptions = { end: LoneMemberChannel; metadata: ParticipantStubMetadata }

/** A server's `LocalParticipant` that a telefunction returned alone: the page's
 *  participant, on a channel of its own to the participant's stub, and the room it lists
 *  its watchers by. That room has the roster and its events the stub sends once someone
 *  receives one of the participant's tracks, and the presence of those of them it
 *  listens to; it knows nobody before. */
class LoneMember implements PageLink, RoomStateOwner {
  readonly participant: ClientParticipant
  readonly remotes: RoomRemotes
  private readonly end: LoneMemberChannel
  private readonly mirror: RoomMirror
  private readonly hidden: boolean
  /** Whose presence it wants: its channel's want. */
  private readonly presence: PresenceWant
  /** Sends its participant's presence at most once per interval, the newest. */
  private readonly presenceTick = new Tick(() => this.sendPresence())
  /** Monotonic counter of client-side presence writes, used to discard
   *  stale server presence notices. */
  private presenceSeq = 0

  constructor({ end, metadata }: LoneMemberOptions) {
    this.end = end
    this.hidden = metadata.hidden === true
    this.mirror = new RoomMirror({
      snapshot: { roomId: metadata.roomId, meta: [], metaSeq: 0, closed: false, members: [] },
      onMemberLeft: () => {},
      onMemberMeta: () => {},
    })
    const { model } = this.mirror
    // Its stub's notices carry its own participant's presence.
    this.presence = new PresenceWant({
      mirror: this.mirror,
      holdsOnPage: (member) => member === metadata.id,
    })
    const state = new RoomState({ model, owner: this })
    this.remotes = new RoomRemotes({ state, adder: 'app' })
    const rewinds = model.metaRewinds
    this.participant = new ClientParticipant({ link: this, participant: metadata, rewinds })
    const { participant } = this
    ownMember(participant)
    if (participant._presenceSerialized !== null) {
      heldPresenceChanged(metadata.roomId, participant.id, participant._presenceSerialized)
    }

    end._subscribeLocal('text', (notice) => this.onNotice(notice))
    end.onClose(() => this.left({ type: 'disconnected' }))
    // Held from its channel's open: before it, the channel reads disconnected.
    end.onOpen(() => holdMember(participant))
    end.onDisconnect(() => participant._onDisconnected())
    end.onReconnect(() => participant._onReconnected())
  }

  get roomId(): string {
    return this.mirror.model.roomId
  }

  get isConnected(): boolean {
    return this.end.isConnected
  }

  /** Its stub takes a text publish as a request. */
  async publishText(_from: string, data: unknown, retain: boolean | undefined): Promise<ChannelPublishAck> {
    const req: Extract<ParticipantStubRequest, { __r: 'req-publish' }> = { __r: 'req-publish', data }
    if (retain) req.retain = true
    return await request(this.end, req)
  }

  publishFrame(framed: Uint8Array, stream: string, lossy: boolean): Promise<ChannelPublishAck> {
    return sendFrame(this.end, framed, stream, lossy)
  }

  /** Its own meta, as the room accepted it, lands here as its stub's `p-meta` notices of
   *  it do; its leave ends it and its channel. */
  async request(_from: string, req: MemberRequest): Promise<unknown> {
    if (req.__r === 'req-set-meta' || req.__r === 'req-update-meta') {
      const accepted = await request(this.end, req)
      this.participant._acceptMeta(accepted)
      return accepted
    }
    const value = await request(this.end, req)
    if (req.__r === 'req-leave') {
      this.left({ type: 'left' })
      void this.end.close()
    }
    return value
  }

  presenceChanged(): void {
    assertUsage(!this.hidden, HIDDEN_PRESENCE_MESSAGE)
    this.presenceSeq++
    this.presenceTick.due()
  }

  /** A newer send takes the place of one still waiting. */
  private sendPresence(): void {
    if (this.end.isClosed) return
    const { id, _presenceSerialized: presence } = this.participant
    this.showOwnPresence(presence)
    const declaration: PresenceDeclaration = {
      __r: 'presence',
      entries: [[id, presence]],
      seq: this.presenceSeq,
    }
    this.end.send(declaration, { lossy: true })
  }

  /** Where it is itself among the people receiving its tracks, and in the page's rooms of its room. */
  private showOwnPresence(presence: string | null): void {
    const { model } = this.mirror
    model.setPresence(this.participant.id, presence)
    heldPresenceChanged(model.roomId, this.participant.id, presence)
  }

  resolveSender(): Sender | null {
    return null
  }

  /** The package fields run on the page's rooms of its room. */
  deliverPrivate(field: string, from: string, data: unknown): void {
    for (const room of roomsOf(this.mirror.model.roomId)) room.state.applyPrivate(field, from, data)
  }

  onWantChanged(change: WantChange): void {
    if (change.kind !== 'presence') return
    this.presence.change(change.member, change.on)
    this.end._setWantParts((): ParticipantStubWantParts => {
      const presence = this.presence.declare()
      if (presence === undefined) return {}
      return { presence }
    })
  }

  reportCallbackError(error: unknown): void {
    reportClientCallbackError(error)
  }

  private onNotice(msg: ParticipantStubNotice): void {
    const { participant } = this
    switch (msg.__r) {
      case 'roster':
      case 'rewound':
      case 'join':
      case 'leave':
        return this.mirror.apply(msg)
      case 'p-meta':
        this.mirror.apply(msg)
        if (msg.id === participant.id) participant._acceptMeta(msg)
        return
      // It shows no room meta.
      case 'update':
        return
      case 'demand':
        return participant._applyDemand(msg.track, msg)
      case 'demand-state':
        return participant._applyDemandState(msg.tracks)
      case 'p-presence':
        if (msg.after < this.presenceSeq) return
        participant._acceptPresence(msg.presence)
        this.showOwnPresence(msg.presence)
        return
      case 'presence':
        void this.presence.apply(msg)
        return
      case 'dm':
        return deliverDm(this.end, participant, inboxMessageFromWire(msg))
      case 'left':
        return this.left(leaveCauseFromWire(msg))
    }
  }

  private left(cause: LeaveCause): void {
    this.presenceTick.stop()
    this.participant._onLeft(cause)
    this.mirror.model.applyClosed({ type: 'disconnected' })
  }
}
