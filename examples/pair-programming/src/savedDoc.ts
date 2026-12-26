export { SavedDoc }

import { DurableObject } from 'cloudflare:workers'
import * as Y from 'yjs'
import { LIMITS } from './limits'
import { newMember, type Member } from './member'
import { PROBLEMS } from './problems'
import { codeOf } from './shared'

const DAY = 24 * 60 * 60 * 1000

/** Keeps the document of one room while nobody is in it, and forgets it some days after its last edit. */
class SavedDoc extends DurableObject<Env> {
  private arriving: Member[] = []

  /** Starts a room with the code of each problem. */
  create(): Uint8Array {
    const doc = new Y.Doc()
    for (const { id, starter } of PROBLEMS) codeOf(doc, id).insert(0, starter)
    const state = Y.encodeStateAsUpdate(doc)
    this.store(state)
    return state
  }

  /** `undefined` if there is no such room. */
  load(): Uint8Array | undefined {
    return this.ctx.storage.kv.get<Uint8Array>('doc')
  }

  /** Takes a whole document, so that what an earlier call lacked is saved with the next. */
  save(state: Uint8Array): void {
    const doc = new Y.Doc()
    Y.applyUpdate(doc, this.load() ?? state)
    Y.applyUpdate(doc, state)
    this.store(Y.encodeStateAsUpdate(doc))
  }

  /** Who someone is in the room. Those who come at the same moment don't see each other in it yet. */
  seat(author: number, others: readonly Member[], name?: string): Member {
    const member = newMember(author, [...others, ...this.arriving], name)
    this.arriving.push(member)
    setTimeout(() => this.arriving.shift(), 1000)
    return member
  }

  async alarm(): Promise<void> {
    await this.ctx.storage.deleteAll()
  }

  private store(state: Uint8Array): void {
    this.ctx.storage.kv.put('doc', state)
    void this.ctx.storage.setAlarm(Date.now() + LIMITS.savedDays * DAY)
  }
}
