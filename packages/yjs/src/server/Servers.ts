export { Servers }

import type { PartEnd, PartOwner, RoomPart } from '@telefunc/room/__internal/server'
import { openPart } from '@telefunc/room/__internal/server'
import { createDeferred, handleCallbackBug, isChannelOverflowError, raceTimeout } from 'telefunc/__internal'
import * as Y from 'yjs'
import type { Caret } from '../carets/carets.js'
import type { ServerCarets } from '../carets/ServerCarets.js'
import { holdsMore, missingIn } from '../shared/compare.js'
import { decodeServerMessage, encodeServerMessage, type ServerMessage } from './serverMessages.js'

/** How long a server may take to answer before another one saves the doc in its place. */
const ANSWER_WITHIN_MS = 2_000
/** What a message holds at most besides an edit: who sent it, and carets. */
const BESIDES_EDIT_BYTES = 1024 * 1024

type Owner = {
  /** This server saves the doc from now on. */
  onHost: () => void
  /** The doc on this server may lack an edit, or another server's save. */
  onSaveAgain: () => void
  onCarets: () => void
  /** Resolves once the host has the edits made here. */
  handIn: () => Promise<void>
  /** Saves the doc on its host. Throws if it cannot be saved. */
  save: () => Promise<void>
  /** Whether all that this server got as the host is saved. */
  isSaved: () => boolean
  onEnd: (cause: PartEnd) => void
}

type Outcome = 'answered' | 'too large' | 'host changed' | 'unheard'

class DocTooLargeError extends Error {
  constructor() {
    super('[@telefunc/yjs] The doc is too large to be sent to another server: give Doc.open() a `load` and a `save`')
  }
}

/** The servers that have a doc open, one of which saves it: the host. Each edit goes to all of them, in one order, also
 *  after an outage. Whoever opens the doc or leaves it agrees with the host. The class is the origin of what the others
 *  bring to the doc. */
class Servers implements PartOwner {
  private part: RoomPart | null = null
  /** Those heard of. A host that is alone tells nobody what is edited. */
  private readonly others = new Set<number>()
  /** How many edits were made here, and how many of them the host has for sure. */
  private made = 0
  private confirmed: { made: number; claim: string } | null = null
  /** The edits made here that wait to go out. */
  private readonly sending = new Set<Promise<void>>()
  /** Resolves with the host's answer. */
  private answer = createDeferred<Outcome>()
  /** Resolves once another server hosts the doc, or none. */
  private hostChange = createDeferred<Outcome>()
  private agreeing: Promise<void> | null = null
  private wasHost = false
  private hasEnded = false

  constructor(
    private readonly doc: Y.Doc,
    private readonly carets: ServerCarets,
    private readonly owner: Owner,
  ) {}

  /** False where the doc is being closed. */
  async open(room: unknown, name: string): Promise<boolean> {
    this.part = await openPart(room, name, this)
    this.wasHost = this.isHost
    return this.part !== null
  }

  get closes() {
    return this.part?.closes ?? null
  }

  get isHost(): boolean {
    return this.part?.isHost === true
  }

  /** Whether an edit was made here that the host may lack, or that the host didn't tell the others. */
  get isAhead(): boolean {
    if (this.isHost) return this.sending.size > 0
    if (this.made === 0) return false
    return this.confirmed?.made !== this.made || this.confirmed.claim !== this.opened.hostClaim
  }

  /** The largest edit that the servers can tell each other. */
  get maxEditBytes(): number {
    if (!this.part) return Infinity
    return this.part.maxMessageBytes - BESIDES_EDIT_BYTES
  }

  allowsCaret(page: string, me: string): boolean {
    return this.opened.allowsPresence(page, me)
  }

  mayStillSave(): Promise<boolean> {
    return this.opened.mayStillSave()
  }

  /** Tells the others what was edited here, and the carets that changed here. */
  publish(update: Uint8Array | undefined, carets: Caret[]): void {
    if (update) this.made++
    if (this.isHost && this.others.size === 0) return
    const sent = this.sendEdit(update, carets)
    if (!update) return
    this.sending.add(sent)
    void sent.then(() => this.sending.delete(sent))
  }

  private async sendEdit(update: Uint8Array | undefined, carets: Caret[]): Promise<void> {
    try {
      await this.send({ kind: 'edit', update, carets })
    } catch (error) {
      if (isChannelOverflowError(error)) handleCallbackBug(error)
      else this.opened.endAs('failed')
    }
  }

  async tellSaveAgain(): Promise<void> {
    await this.send({ kind: 'saveAgain' }).catch(() => {})
  }

  /** Afterwards the host has all edits that this server has, and the other way around. The host itself asks the others,
   *  whose answers are edits like any other. */
  async agree(): Promise<void> {
    while (this.agreeing) await this.agreeing
    this.agreeing = this.agreeOnce()
    try {
      await this.agreeing
    } finally {
      this.agreeing = null
    }
  }

  private async agreeOnce(): Promise<void> {
    while (!this.hasEnded && !this.isHost) {
      const { made } = this
      const claim = this.opened.hostClaim
      const outcome = await this.askHost()
      if (outcome === 'answered' && claim && claim === this.opened.hostClaim) {
        this.confirmed = { made, claim }
        if (made === this.made) return
      }
      if (outcome === 'too large') throw new DocTooLargeError()
      if (outcome === 'unheard') await this.opened.takeOver()
    }
    if (this.hasEnded) return
    await Promise.all(this.sending)
    if (this.opened.hadHost || this.others.size > 0) await this.ask('askAll')
  }

  private async askHost(): Promise<Outcome> {
    const { answer, hostChange } = this
    await this.ask('askHost')
    return await raceTimeout(
      Promise.race([answer.promise, hostChange.promise]),
      ANSWER_WITHIN_MS,
      () => 'unheard' as const,
    )
  }

  private async ask(kind: 'askHost' | 'askAll'): Promise<void> {
    await this.send({ kind, snapshot: Y.snapshot(this.doc), carets: this.carets.ofPagesHere })
  }

  /** After a failover: Redis may have lost a message that some servers have, and may name a host of before. While the
   *  doc is still opening, its first `agree()` is to come. */
  private async agreeAgain(): Promise<void> {
    if (!this.part || this.agreeing) return
    try {
      await this.agree()
    } catch {
      this.opened.endAs('failed')
    }
  }

  /** False if a different host needs our edits. */
  async requestSave(): Promise<boolean> {
    if (this.confirmed === null && !this.isHost) await this.agree()
    if (this.isHost) {
      await this.owner.save()
      return true
    }
    const { confirmed } = this
    if (confirmed === null || (this.hasEnded && this.made > confirmed.made)) return false
    let isSaved = false
    try {
      isSaved = await this.opened.requestSave(confirmed.claim)
      return isSaved
    } finally {
      // The host that got our edits may be gone at the next try.
      if (!isSaved) this.confirmed = null
    }
  }

  /** Closes the doc on every server. */
  async close(): Promise<void> {
    await this.opened.close()
  }

  /** This server has the doc open no more. */
  async leave(): Promise<void> {
    this.hasEnded = true
    const { part } = this
    if (!part) return
    if (!this.isHost || this.others.size > 0) void this.send({ kind: 'leave' }).catch(() => {})
    await part.leave()
  }

  onMessage(bytes: Uint8Array): void {
    const message = decodeServerMessage(bytes)
    const { kind, from, to, update, snapshot, carets = [] } = message
    if (from === this.doc.clientID) return
    if (kind === 'leave') {
      this.others.delete(from)
      return
    }
    this.others.add(from)
    if (update) Y.applyUpdate(this.doc, update, Servers)
    // It builds on an edit that this server lacks
    if (this.doc.store.pendingStructs) void this.agreeAgain()
    for (const caret of carets) this.carets.set(caret)
    if (carets.length > 0) this.owner.onCarets()
    if (kind === 'askAll' || (kind === 'askHost' && this.isHost)) void this.reply(message)
    if (kind === 'saveAgain') this.owner.onSaveAgain()
    if (to !== this.doc.clientID) return
    if (snapshot && holdsMore(this.doc, snapshot)) this.publish(missingIn(snapshot, this.doc), [])
    if (kind === 'answer') this.answered('answered')
    if (kind === 'tooLarge') this.answered('too large')
  }

  private answered(outcome: Outcome): void {
    this.answer.resolve(outcome)
    this.answer = createDeferred()
  }

  private async reply({ kind, from: to, snapshot }: ServerMessage): Promise<void> {
    const answer: Omit<ServerMessage, 'from'> = {
      kind: 'answer',
      to,
      snapshot: Y.snapshot(this.doc),
      carets: this.carets.ofPagesHere,
    }
    if (kind === 'askHost') answer.carets = this.carets.all
    if (snapshot && holdsMore(this.doc, snapshot)) answer.update = missingIn(snapshot, this.doc)
    try {
      await this.send(answer)
    } catch (error) {
      if (isChannelOverflowError(error)) await this.send({ kind: 'tooLarge', to }).catch(() => {})
    }
  }

  onHostChange(): void {
    this.hostChange.resolve('host changed')
    this.hostChange = createDeferred()
    const { wasHost, isHost } = this
    this.wasHost = isHost
    if (isHost) this.owner.onHost()
    else if (wasHost) void this.agreeAgain()
  }

  /** The server that showed their caret may be gone. */
  onParticipantLeft(me: string): void {
    if (this.carets.set([me, 0, null])) this.owner.onCarets()
  }

  handIn(): Promise<void> {
    return this.owner.handIn()
  }

  save(): Promise<void> {
    return this.owner.save()
  }

  isSaved(): boolean {
    return this.owner.isSaved()
  }

  onEnd(cause: PartEnd): void {
    this.owner.onEnd(cause)
  }

  private get opened(): RoomPart {
    if (!this.part) throw new Error('[@telefunc/yjs] The doc is not open')
    return this.part
  }

  private async send(message: Omit<ServerMessage, 'from'>): Promise<void> {
    await this.opened.publish(encodeServerMessage({ ...message, from: this.doc.clientID }))
  }
}
