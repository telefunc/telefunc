export { LoneMember }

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
import { HIDDEN_PRESENCE_MESSAGE, publishAck, roomResultValue } from '../shared/errors.js'
import { RoomState, type RoomStateOwner, type WantChange } from '../shared/RoomState.js'
import { RoomRemotes } from '../shared/RoomView.js'
import { ClientParticipant, reportClientCallbackError, type PageLink } from './ClientParticipant.js'
import { deliverDm, request } from './stubChannel.js'
import { RoomMirror } from './RoomMirror.js'
import { PresenceWant } from './PresenceWant.js'
import { heldPresenceChanged, ownMember, roomsOf } from './page.js'
import { PresenceTick } from '../shared/PresenceTick.js'
import { assertUsage } from '../utils/assert.js'
import type { Sender } from '../types.js'

/** A participant stub's channel: it relays the stub's notices, and takes no text publish (one goes as a request). */
type LoneMemberChannel = ClientBroadcast<ParticipantStubNotice, never>
type LoneMemberOptions = { end: LoneMemberChannel; metadata: ParticipantStubMetadata }

/** A server's `LocalParticipant` that a telefunction returned alone: the page's participant, on a channel of its own
 *  to the participant's stub, and the room it lists its watchers by. */
class LoneMember implements PageLink {
  readonly participant: ClientParticipant
  private readonly end: LoneMemberChannel
  private readonly room: LoneRoom
  private readonly hidden: boolean
  /** Sends its participant's presence at most once per interval, the newest. */
  private readonly presenceTick = new PresenceTick(() => this.sendPresence())
  /** Monotonic counter of client-side presence writes, used to discard stale server presence notices. */
  private presenceSeq = 0

  constructor({ end, metadata }: LoneMemberOptions) {
    this.end = end
    this.hidden = metadata.hidden === true
    this.room = new LoneRoom({ metadata, end })
    const rewinds = this.room.mirror.model.metaRewinds
    this.participant = new ClientParticipant({ link: this, participant: metadata, rewinds })
    const { participant } = this
    ownMember(participant)
    if (participant._presenceSerialized !== null) {
      heldPresenceChanged(this.room.id, participant.id, participant._presenceSerialized)
    }

    end._subscribeLocal('text', (notice) => this.onNotice(notice))
    end.onClose(() => {
      this.presenceTick.stop()
      participant._onLeft({ type: 'disconnected' })
      this.room.mirror.model.applyClosed({ type: 'disconnected' })
    })
    // Held from its channel's open: before it, the channel reads disconnected.
    end.onOpen(() => participant._holdOnPage())
    end.onDisconnect(() => participant._onDisconnected())
    end.onReconnect(() => participant._onReconnected())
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

  async publishFrame(framed: Uint8Array, stream: string, lossy: boolean): Promise<ChannelPublishAck> {
    return publishAck(await roomResultValue(this.end._publishBinaryUnreported(framed, stream, lossy)))
  }

  /** Its own meta, as the room accepted it, lands here as its stub's `p-meta` notices of it do; its leave ends it and
   *  its channel. */
  async request(_from: string, req: MemberRequest): Promise<unknown> {
    if (req.__r === 'req-set-meta' || req.__r === 'req-update-meta') {
      const accepted = await request(this.end, req)
      this.participant._acceptMeta(accepted)
      return accepted
    }
    const value = await request(this.end, req)
    if (req.__r === 'req-leave') {
      this.presenceTick.stop()
      this.participant._onLeft({ type: 'left' })
      this.room.mirror.model.applyClosed({ type: 'disconnected' })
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
    const { id, _presenceSerialized } = this.participant
    heldPresenceChanged(this.room.id, id, _presenceSerialized)
    this.end.send(
      { __r: 'presence', entries: [[id, _presenceSerialized]], seq: this.presenceSeq } satisfies PresenceDeclaration,
      { lossy: true },
    )
  }

  resolveSender(): Sender | null {
    return null
  }

  get remotes(): RoomRemotes {
    return this.room.remotes
  }

  /** The package fields run on the page's rooms of its room. */
  deliverPrivate(field: string, from: string, data: unknown): void {
    for (const room of roomsOf(this.room.id)) room.state.applyPrivate(field, from, data)
  }

  private onNotice(msg: ParticipantStubNotice): void {
    const { participant } = this
    switch (msg.__r) {
      case 'roster':
      case 'rewound':
      case 'join':
      case 'leave':
        return this.room.mirror.apply(msg)
      case 'p-meta':
        this.room.mirror.apply(msg)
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
        heldPresenceChanged(this.room.id, participant.id, msg.presence)
        return
      case 'presence':
        return this.room.presence.apply(msg)
      case 'dm':
        return deliverDm(this.end, participant, inboxMessageFromWire(msg))
      case 'left':
        this.presenceTick.stop()
        return participant._onLeft(leaveCauseFromWire(msg))
    }
  }
}

type LoneRoomOptions = { metadata: ParticipantStubMetadata; end: LoneMemberChannel }

/** The room a `me` returned alone lists its watchers by: the roster and its events its stub sends once someone
 *  receives one of its tracks, and the presence of those of them it listens to; it knows nobody before. */
class LoneRoom implements RoomStateOwner {
  readonly mirror: RoomMirror
  readonly remotes: RoomRemotes
  /** Whose presence it wants: its channel's want. */
  readonly presence: PresenceWant
  private readonly end: LoneMemberChannel

  constructor({ metadata: { roomId, id }, end }: LoneRoomOptions) {
    this.end = end
    this.mirror = new RoomMirror({
      snapshot: { roomId, meta: [], metaSeq: 0, closed: false, members: [] },
      onMemberLeft: () => {},
      onMemberMeta: () => {},
    })
    // Its stub's notices carry its own participant's presence.
    this.presence = new PresenceWant({ model: this.mirror.model, holdsOnPage: (member) => member === id })
    const state = new RoomState({ model: this.mirror.model, owner: this })
    this.remotes = new RoomRemotes({ state, adder: 'app' })
  }

  get id(): string {
    return this.mirror.model.roomId
  }

  onWantChanged(change: WantChange): void {
    if (change.kind !== 'presence') return
    this.presence.change(change.member, change.on)
    this.end._setWantParts((): ParticipantStubWantParts => {
      const presence = this.presence.declare()
      return presence === undefined ? {} : { presence }
    })
  }

  reportCallbackError(error: unknown): void {
    reportClientCallbackError(error)
  }
}
