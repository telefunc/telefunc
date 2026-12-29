export { Servers }

import type { PartEnd, PartOwner, RoomPart } from '@telefunc/room/__internal/server'
import { openPart } from '@telefunc/room/__internal/server'
import { createDeferred, handleCallbackBug, isChannelOverflowError, raceTimeout } from 'telefunc/__internal'
import * as Y from 'yjs'
import type { Caret } from '../carets/carets.js'
import type { ServerCarets } from '../carets/ServerCarets.js'
import { holdsMore } from '../shared/compare.js'
import { decodeServerMessage, encodeServerMessage, type ServerMessage } from './serverMessages.js'

/** How long a server may take to answer before another one saves the doc in its place. */
const ANSWER_WITHIN_MS = 2_000
const TRY_AGAIN_AFTER_MS = 2_000
/** What a message holds at most besides an edit: who sent it, and carets. */
const BESIDES_EDIT_BYTES = 1024 * 1024

type Owner = {
  /** This server saves the doc from now on. */
  onHost: () => void
  /** The doc on this server may lack an edit, or another server's save. */
  onSaveAgain: () => void
  onCarets: () => void
  onEnd: (cause: PartEnd) => void
}

type Outcome = 'answered' | 'too large' | 'host changed' | 'unheard'

class DocTooLargeError extends Error {
  constructor() {
    super('[@telefunc/yjs] The doc is too large to be sent to another server: give Doc.open() a `load` and a `save`')
  }
}

/** The servers that have a doc open, one of which saves it: the host. Each edit goes to all of them, in one order.
 *  Whoever may have missed something asks: the host asks every server, any other the host. The class is the origin of
 *  what the others bring to the doc. */
class Servers implements PartOwner {
  private part: RoomPart | null = null
  /** Those heard of. A host that is alone tells nobody what is edited. */
  private readonly others = new Set<number>()
  /** How many edits were made here, and how many of them the host has for sure. */
  private made = 0
  private confirmed = 0
  /** The edits made here that aren't sent yet. */
  private readonly untold = new Set<Uint8Array>()
  /** Resolves with the host's answer. */
  private answer = createDeferred<Outcome>()
  /** Resolves once another server hosts the doc, or none. */
  private hostChange = createDeferred<Outcome>()
  private agreeing: Promise<void> | null = null
  /** Whether `agreeAgain()` waits to begin. */
  private mustAgree = false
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
    return this.part !== null
  }

  get isHost(): boolean {
    return this.part?.isHost === true
  }

  /** Whether an edit was made here that the host may lack, or that the host didn't tell the others. */
  get isAhead(): boolean {
    if (this.isHost) return this.untold.size > 0
    return this.made > this.confirmed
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
  async publish(update: Uint8Array | undefined, carets: Caret[]): Promise<void> {
    if (update) this.made++
    if (this.isHost && this.others.size === 0) return
    if (update) this.untold.add(update)
    try {
      await this.send({ kind: 'edit', update, carets })
    } catch (error) {
      if (!isChannelOverflowError(error)) return void this.agreeAgain()
      handleCallbackBug(error)
    }
    if (update) this.untold.delete(update)
  }

  private async tellUntold(): Promise<void> {
    for (const update of this.untold) {
      await this.send({ kind: 'edit', update })
      this.untold.delete(update)
    }
  }

  async tellSaveAgain(): Promise<void> {
    await this.send({ kind: 'saveAgain' }).catch(() => {})
  }

  /** Afterwards the host has all edits that this server has, and the other way around. The host itself tells the others
   *  what they lack and asks them, whose answers are edits like any other. Tries for `within` milliseconds, then throws. */
  async agree({ within }: { within: number }): Promise<void> {
    this.agreeing = this.agreeUntil(Date.now() + within)
    try {
      await this.agreeing
    } finally {
      this.agreeing = null
    }
  }

  private async agreeUntil(deadline: number): Promise<void> {
    while (!this.hasEnded) {
      try {
        return await this.agreeOnce()
      } catch (error) {
        const isLastTry = Date.now() + TRY_AGAIN_AFTER_MS > deadline
        if (isLastTry || error instanceof DocTooLargeError) throw error
        await sleep(TRY_AGAIN_AFTER_MS)
      }
    }
  }

  private async agreeOnce(): Promise<void> {
    while (!this.hasEnded && !this.isHost) {
      const { made } = this
      const outcome = await this.askHost()
      if (outcome === 'answered' && made === this.made) {
        this.confirmed = made
        this.untold.clear()
        return
      }
      if (outcome === 'too large') throw new DocTooLargeError()
      if (outcome === 'unheard') await this.opened.takeOver()
    }
    if (!this.isHost) return
    await this.tellUntold()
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

  /** Until it did: what this server or the others have may not have arrived. */
  private async agreeAgain(): Promise<void> {
    if (this.mustAgree) return
    this.mustAgree = true
    await this.agreeing?.catch(() => {})
    this.mustAgree = false
    try {
      await this.agree({ within: Infinity })
    } catch (error) {
      handleCallbackBug(error)
    }
  }

  /** This server has the doc open no more. */
  async leave(): Promise<void> {
    this.hasEnded = true
    const { part } = this
    if (!part) return
    if (!this.isHost || this.others.size > 0) await this.send({ kind: 'leave' }).catch(() => {})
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
    for (const caret of carets) this.carets.set(caret)
    if (carets.length > 0) this.owner.onCarets()
    if (kind === 'askAll' || (kind === 'askHost' && this.isHost)) void this.reply(message)
    if (kind === 'saveAgain') this.owner.onSaveAgain()
    if (to !== this.doc.clientID) return
    if (snapshot && holdsMore(this.doc, snapshot)) void this.publish(missingIn(snapshot, this.doc), [])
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
    if (isHost) {
      // Else it asks the others next
      if (!this.agreeing) void this.agreeAgain()
      this.owner.onHost()
    } else if (wasHost) {
      // Another may host the doc without having it open, after a failover
      void this.agreeAgain()
    }
  }

  onMissed(): void {
    this.carets.forgetOthers()
    this.owner.onCarets()
    void this.agreeAgain()
  }

  /** The server that showed their caret may be gone. */
  onParticipantLeft(me: string): void {
    if (this.carets.set([me, 0, null])) this.owner.onCarets()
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

function sleep(ms: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, ms))
}

function missingIn(snapshot: Y.Snapshot, doc: Y.Doc): Uint8Array {
  return Y.encodeStateAsUpdate(doc, Y.encodeStateVector(snapshot.sv))
}
