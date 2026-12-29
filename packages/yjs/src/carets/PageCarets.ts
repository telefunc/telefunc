export { PageCarets }

import type { ClientReviverContext } from 'telefunc/client'
import { Tick } from 'telefunc/__internal'
import type { ParticipantMeta } from '@telefunc/room'
import { caretsMessage, readNamedCarets, watchMessage } from '../shared/syncMessages.js'
import type { Caret } from './carets.js'

type Channel = Pick<ReturnType<ClientReviverContext['createChannel']>, 'isClosed' | 'sendBinary'>

/** `state`: their awareness state, as JSON. */
type OtherCaret = { clientID: number; state: string; meta: ParticipantMeta }

/** The carets in a page's doc: those of the page's own participants, which it tells the server, and the others', which
 *  the server tells it once it watches. */
class PageCarets {
  /** The carets of others, by participant, in the order they were first shown. */
  readonly others = new Map<string, OtherCaret>()
  /** Also the ones taken away, which a message that was replaced may not have told. */
  private readonly own = new Map<string, Caret>()
  private readonly tick = new Tick(() => this.tellOwn())
  private readonly watchers = new Set<() => void>()
  /** None on a server. */
  private channel: Channel | null = null

  constructor(readonly roomId: string) {}

  get isOnPage(): boolean {
    return this.channel !== null
  }

  connect(channel: Channel): void {
    this.channel = channel
    if (this.watchers.size > 0) void channel.sendBinary(watchMessage())
    if (this.own.size > 0) this.tellOwn()
  }

  /** Whoever leaves while the page has no connection would stay. */
  disconnected(): void {
    this.others.clear()
    this.changed()
  }

  /** Whether the message was about carets. */
  receive(message: Uint8Array): boolean {
    const carets = readNamedCarets(message)
    if (!carets) return false
    for (const [me, clientID, state, newMeta] of carets) {
      const meta = newMeta ?? this.others.get(me)?.meta ?? {}
      if (state === null) this.others.delete(me)
      else this.others.set(me, { clientID, state, meta })
    }
    this.changed()
    return true
  }

  /** What a participant of this page shows. */
  show(caret: Caret): void {
    this.own.set(caret[0], caret)
    this.tick.due()
  }

  watch(callback: () => void): () => void {
    this.watchers.add(callback)
    if (this.watchers.size === 1 && this.channel?.isClosed === false) void this.channel.sendBinary(watchMessage())
    return () => void this.watchers.delete(callback)
  }

  private changed(): void {
    for (const callback of this.watchers) callback()
  }

  /** A newer message takes the place of one still waiting. */
  private tellOwn(): void {
    if (this.channel?.isClosed !== false) return
    void this.channel.sendBinary(caretsMessage([...this.own.values()]), { lossy: true })
  }
}
