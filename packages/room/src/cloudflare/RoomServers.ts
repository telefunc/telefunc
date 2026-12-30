export { RoomServers }

import type { CloudflareExtensionKit, ServerEnd, SqlStore } from 'telefunc/__internal'
import { cellSelection, type CommitTarget } from '../backend/contract.js'
import { encodeLaneKey } from '../backend/laneKey.js'
import { publicHead, type StoredHead } from '../backend/semantics.js'
import type { RoomIncarnation } from '../server/common/protocol.js'
import { reportRoomError } from '../server/common/reportRoomError.js'
import { DEMAND_LANE, encodeDemandPage, openConfig } from '../server/lanes/lanes.js'
import {
  HOST_CELL_KEY,
  LEASE_CELL_PREFIX,
  PART_CELL_PREFIX,
  lastIdOfCellKey,
  leaseMemberCellPrefix,
  leaseViewCellPrefix,
} from '../server/store/cells.js'
import { hostRecordIn } from '../server/store/host.js'
import { releasesOf } from '../server/store/part.js'
import { serverOfLease } from '../server/store/RoomLease.js'
import type { RoomOperationRequest } from '../server/store/roomOperations.js'
import { leaveCauseToWire } from '../shared/protocol.js'
import { routeScope } from './routes.js'
import { cellKeys, hasCell, heldCell, readListedRoomId, readLiveHead, storedCells } from './storage.js'

/** How long a server has to connect again before it is asked, and how long after that. */
const RECONNECT_MS = 5_000
const ASK_AGAIN_MS = 30_000

type RoomServersOptions = {
  servers: CloudflareExtensionKit['servers']
  isHere: CloudflareExtensionKit['isHere']
  sql: SqlStore
  /** Runs operations of the open room, all or none. */
  runTogether(inc: string, requests: readonly RoomOperationRequest[]): void
  commitLane(target: CommitTarget, payload: Uint8Array): Promise<unknown>
}

/** Who is gone of the servers that host people, pages, parts or the host of a room, found
 *  out by its authority: a server is there while its connection is, and one without is asked
 *  until it connects or is gone. What a server hosted is under its leases, whose ids name it,
 *  so no list of servers is kept beside them. */
class RoomServers {
  private readonly options: RoomServersOptions
  /** When the servers without a connection are asked next, null while there is none. */
  private askAt: number | null = null

  constructor(options: RoomServersOptions) {
    this.options = options
  }

  /** One whose connection broke is missing until it is back, or known to be gone. */
  async ended(server: string, end: ServerEnd): Promise<void> {
    if (end !== 'broke') await this.remove(server)
  }

  /** When `askMissing()` is due, `Infinity` while every server that hosts something here has
   *  its connection. */
  nextAsk(now: number, head: StoredHead | null): number {
    if (this.missing(head).length === 0) this.askAt = null
    else this.askAt ??= now + RECONNECT_MS
    return this.askAt ?? Infinity
  }

  async askMissing(now: number): Promise<void> {
    if (this.askAt === null || this.askAt > now) return
    this.askAt = now + ASK_AGAIN_MS
    const head = readLiveHead(this.options.sql, now)
    await Promise.all(this.missing(head).map((server) => this.removeIfGone(server)))
  }

  /** The servers that host something here and have no connection. */
  private missing(head: StoredHead | null): string[] {
    if (head?.state !== 'open' || head.currentInc === null) return []
    const inc = head.currentInc
    const missing = new Set<string>()
    for (const id of this.leases(inc)) {
      const server = serverOfLease(id)
      if (!this.options.servers.hasServer(server) && this.hosts(inc, id)) missing.add(server)
    }
    return [...missing]
  }

  private async removeIfGone(server: string): Promise<void> {
    try {
      if (!(await this.options.isHere(server))) await this.remove(server)
    } catch (error) {
      // It is asked again while it hosts something here.
      reportRoomError(error)
    }
  }

  /** What the server hosted leaves, and the others drop what it told them it receives. */
  private async remove(server: string): Promise<void> {
    const room = this.openRoom()
    if (room === null) return
    const leases = this.leases(room.inc).filter((id) => serverOfLease(id) === server)
    if (leases.length > 0) {
      const removal = leases.flatMap((id) => this.removalOf(room, id))
      this.options.runTogether(room.inc, removal)
    }
    await this.dropDemand(room, server)
  }

  private removalOf({ inc, hold }: RoomIncarnation, lease: string): RoomOperationRequest[] {
    const { sql } = this.options
    const requests: RoomOperationRequest[] = []
    const cause = leaveCauseToWire({ type: 'disconnected' })
    for (const key of cellKeys(sql, inc, leaseMemberCellPrefix(lease))) {
      requests.push({ name: 'leave', args: { id: lastIdOfCellKey(key), cause, hold } })
    }
    for (const key of cellKeys(sql, inc, leaseViewCellPrefix(lease))) {
      requests.push({ name: 'removeView', args: { key, hold } })
    }
    for (const args of releasesOf(this.parts(inc), [lease])) {
      requests.push({ name: 'releasePart', args })
    }
    requests.push({ name: 'dropLease', args: { id: lease, host: inc } })
    return requests
  }

  /** As if the server told all of its demand again and that was nothing. */
  private async dropDemand({ id: roomId, inc }: RoomIncarnation, server: string): Promise<void> {
    const { servers, commitLane } = this.options
    if (servers.takersOf([routeScope(inc, encodeLaneKey(DEMAND_LANE))]).length === 0) return
    const nothing = [{ kind: 'again', again: true } as const, { kind: 'again', again: false } as const]
    const page = encodeDemandPage({ __r: 'demand', instance: server, page: 0, wants: nothing })
    await commitLane({ roomId, inc, lane: DEMAND_LANE }, page)
  }

  /** The ids of the room's leases, those that lapsed or ended too. */
  private leases(inc: string): string[] {
    return [...new Set(cellKeys(this.options.sql, inc, LEASE_CELL_PREFIX).map(lastIdOfCellKey))]
  }

  private hosts(inc: string, lease: string): boolean {
    const { sql } = this.options
    if (hasCell(sql, inc, leaseMemberCellPrefix(lease)) || hasCell(sql, inc, leaseViewCellPrefix(lease))) return true
    if (hostRecordIn(heldCell(sql, inc, HOST_CELL_KEY))?.holder?.lease === lease) return true
    return releasesOf(this.parts(inc), [lease]).length > 0
  }

  private parts(inc: string): ReadonlyMap<string, Uint8Array> {
    return storedCells(this.options.sql, inc, cellSelection({ prefix: PART_CELL_PREFIX }), Date.now()).cells
  }

  private openRoom(): RoomIncarnation | null {
    const { sql } = this.options
    const id = readListedRoomId(sql)
    const head = readLiveHead(sql, Date.now())
    if (id === null || head === null) return null
    const config = openConfig(publicHead(head, head.config))
    if (config === null) return null
    return { id, inc: config.inc, hold: config.hold }
  }
}
