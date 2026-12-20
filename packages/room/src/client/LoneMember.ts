export { LoneMember }

import type { ChannelPublishAck, ClientBroadcast } from 'telefunc/__internal'
import {
  inboxMessageFromWire,
  leaveCauseFromWire,
  type MemberRequest,
  type ParticipantStubMetadata,
  type ParticipantStubNotice,
  type ParticipantStubRequest,
  type PresenceDeclaration,
} from '../shared/protocol.js'
import { HIDDEN_PRESENCE_MESSAGE, publishAck, roomResultValue } from '../shared/errors.js'
import { RoomState, type RoomStateOwner, type WantChange } from '../shared/RoomState.js'
import { RoomRemotes } from '../shared/RoomView.js'
import { ClientParticipant, reportClientCallbackError, type PageLink } from './ClientParticipant.js'
import { deliverDm, request } from './stubChannel.js'
import { RoomMirror } from './RoomMirror.js'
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
    this.room = new LoneRoom(metadata)
    const rewinds = this.room.mirror.model.metaRewinds
    this.participant = new ClientParticipant({ link: this, participant: metadata, rewinds })
    const { participant } = this
    ownMember(participant)
    if (participant._presenceSerialized !== null) {
      heldPresenceChanged(this.room.id, participant.id, participant._presenceSerialized)
    }

    end._subscribeLocal('text', (notice) => this.onNotice(notice))
    end.onClose(() => {
      this.stop()
      participant._onLeft({ type: 'disconnected' })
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
      this.stop()
      this.participant._onLeft({ type: 'left' })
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
      case 'presence':
        if (msg.after < this.presenceSeq) return
        participant._acceptPresence(msg.presence)
        heldPresenceChanged(this.room.id, participant.id, msg.presence)
        return
      case 'dm':
        return deliverDm(this.end, participant, inboxMessageFromWire(msg))
      case 'left':
        this.stop()
        return participant._onLeft(leaveCauseFromWire(msg))
    }
  }

  private stop(): void {
    this.presenceTick.stop()
    this.room.stopFollowing()
  }
}

/** The room a `me` returned alone lists its watchers by: the roster and its events its stub sends once someone
 *  receives one of its tracks; it knows nobody before. The stub's channel carries no message of the room: a watcher's
 *  presence comes from the page's open room of the same id. */
class LoneRoom implements RoomStateOwner {
  readonly mirror: RoomMirror
  readonly remotes: RoomRemotes
  /** What stops following each watcher's presence on the page's open room. */
  private readonly followed = new Map<string, () => void>()

  constructor({ roomId }: ParticipantStubMetadata) {
    this.mirror = new RoomMirror({
      snapshot: { roomId, meta: [], metaSeq: 0, closed: false, members: [] },
      onMemberLeft: () => {},
      onMemberMeta: () => {},
    })
    const state = new RoomState({ model: this.mirror.model, owner: this })
    this.remotes = new RoomRemotes({ state, adder: 'app' })
  }

  get id(): string {
    return this.mirror.model.roomId
  }

  onWantChanged(change: WantChange): void {
    if (change.kind !== 'presence' || change.member === null) return
    const { member, on } = change
    if (on) return this.follow(member)
    this.followed.get(member)?.()
    this.followed.delete(member)
    this.mirror.model.setPresence(member, null)
  }

  /** Copies `member`'s presence from a live room view of this id, switching if that view closes. */
  private follow(member: string, exclude?: unknown): void {
    for (const room of roomsOf(this.id)) {
      if (room === exclude || room.state.model.closedCause !== null) continue
      const entry = room.state.model.entry(member)
      if (!entry) continue
      const copy = () => void this.mirror.model.setPresence(member, entry.presence)
      const stopPresence = room.state.onMemberPresence(copy, { entry, adder: 'app', options: undefined })
      const stopClose = room.state.onClose(
        () => {
          if (this.followed.get(member) !== stop) return
          this.followed.delete(member)
          this.follow(member, room)
        },
        undefined,
        'app',
      )
      const stop = () => {
        stopPresence()
        stopClose()
      }
      this.followed.set(member, stop)
      return
    }
  }

  stopFollowing(): void {
    for (const stop of this.followed.values()) stop()
    this.followed.clear()
  }

  reportCallbackError(error: unknown): void {
    reportClientCallbackError(error)
  }
}
