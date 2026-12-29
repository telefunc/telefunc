export { SavedDoc }
export type { DocName }

import { DurableObject } from 'cloudflare:workers'
import * as Y from 'yjs'
import { LIMITS } from './limits'
import { newMember, type Member } from './member'
import { PROBLEMS } from './problems'
import { codeOf } from './shared'

const HOUR = 60 * 60 * 1000

type DocName = 'code' | 'progress'

/** Keeps the documents of one room, and forgets them a day after the last edit. */
class SavedDoc extends DurableObject {
  private arriving: Member[] = []

  /** Starts a room with the code of each problem. */
  async create(): Promise<void> {
    const doc = new Y.Doc()
    for (const { id, starter } of PROBLEMS) codeOf(doc, id).insert(0, starter)
    await this.save('code', Y.encodeStateAsUpdate(doc))
  }

  exists(): boolean {
    return this.load('code') !== null
  }

  load(name: DocName): Uint8Array | null {
    return this.ctx.storage.kv.get<Uint8Array>(name) ?? null
  }

  async save(name: DocName, bytes: Uint8Array): Promise<void> {
    this.ctx.storage.kv.put(name, bytes)
    await this.ctx.storage.setAlarm(Date.now() + LIMITS.savedHours * HOUR)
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
}
