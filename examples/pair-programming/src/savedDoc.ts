export { SavedDoc }

import { DurableObject } from 'cloudflare:workers'
import * as Y from 'yjs'
import { LIMITS } from './limits'
import { newMember, type Member } from './member'
import { PROBLEMS } from './problems'
import { codeOf } from './shared'

const WRITE_EVERY_MS = 1000
const DAY = 24 * 60 * 60 * 1000

/** Keeps the document of one room while nobody is in it, and forgets it some days after its last edit. */
class SavedDoc extends DurableObject<Env> {
  private doc: Y.Doc | undefined
  private isWriteDue = false
  private arriving: Member[] = []

  constructor(ctx: DurableObjectState, env: Env) {
    super(ctx, env)
    const state = ctx.storage.kv.get<Uint8Array>('doc')
    if (state) this.merge(state)
  }

  /** Starts a room with the code of each problem. */
  create(): Uint8Array {
    const doc = new Y.Doc()
    for (const { id, starter } of PROBLEMS) codeOf(doc, id).insert(0, starter)
    const state = Y.encodeStateAsUpdate(doc)
    this.merge(state)
    this.write()
    return state
  }

  /** `undefined` if there is no such room. */
  load(): Uint8Array | undefined {
    if (this.doc) return Y.encodeStateAsUpdate(this.doc)
  }

  /** Takes a whole document, so that what an earlier call lacked is saved with the next. */
  save(state: Uint8Array): void {
    this.merge(state)
    if (!this.isWriteDue) setTimeout(() => this.write(), WRITE_EVERY_MS)
    this.isWriteDue = true
  }

  /** Who someone is in the room. Those who come at the same moment don't see each other in it yet. */
  seat(author: number, others: readonly Member[], name?: string): Member {
    const member = newMember(author, [...others, ...this.arriving], name)
    this.arriving.push(member)
    setTimeout(() => this.arriving.shift(), 1000)
    return member
  }

  async alarm(): Promise<void> {
    // Someone just edited: the write sets the next alarm
    if (this.isWriteDue) return
    this.doc = undefined
    await this.ctx.storage.deleteAll()
  }

  private merge(state: Uint8Array): void {
    this.doc ??= new Y.Doc()
    Y.applyUpdate(this.doc, state)
  }

  private write(): void {
    this.isWriteDue = false
    this.ctx.storage.kv.put('doc', this.load())
    void this.ctx.storage.setAlarm(Date.now() + LIMITS.savedDays * DAY)
  }
}
