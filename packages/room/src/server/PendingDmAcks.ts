export { PendingDmAcks }

import { assertIsNotBrowser } from '../utils/assertIsNotBrowser.js'
import type { RoomResult } from '../shared/protocol.js'
import { toggleEntry } from '../utils/sets.js'
assertIsNotBrowser()

/** What a wait is filed under once its message went to the room's host. */
const HOST = 'host'

type PendingDmAck = { from: string; to: string; settle: (reply: RoomResult) => void }

/** In-flight `send(…, { ack: true })`s by `ackId`, indexed by both ends too, so a
 *  leave settles only the ones it strands. */
class PendingDmAcks {
  private readonly byId = new Map<string, PendingDmAck>()
  private readonly byMember = new Map<string, Set<string>>()

  add(ackId: string, pending: PendingDmAck): void {
    this.byId.set(ackId, pending)
    for (const member of [pending.from, pending.to]) toggleEntry(this.byMember, member, ackId, true)
  }

  /** The wait's message goes to the room's host now, who never leaves: the wait ends with
   *  the host's run. One whose rule still decides may go to the next run. */
  sentToHost(ackId: string): void {
    const pending = this.delete(ackId)
    if (pending !== undefined) this.add(ackId, { ...pending, to: HOST })
  }

  settle(ackId: string, reply: RoomResult): void {
    this.delete(ackId)?.settle(reply)
  }

  delete(ackId: string): PendingDmAck | undefined {
    const pending = this.byId.get(ackId)
    if (!pending) return undefined
    this.byId.delete(ackId)
    for (const member of [pending.from, pending.to]) {
      toggleEntry(this.byMember, member, ackId, false)
    }
    return pending
  }

  /** Whether the member sends or receives a wait. */
  waitsOn(member: string): boolean {
    return this.byMember.has(member)
  }

  /** Settles every wait the member sends or receives. */
  settleMember(member: string, reply: RoomResult): void {
    for (const ackId of this.byMember.get(member) ?? []) this.settle(ackId, reply)
  }

  /** The waits whose message went to the room's host until now. */
  sentToHostUntilNow(): string[] {
    return [...(this.byMember.get(HOST) ?? [])]
  }

  settleAll(reply: RoomResult): void {
    for (const ackId of this.byId.keys()) this.settle(ackId, reply)
  }
}
