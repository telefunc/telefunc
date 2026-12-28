export { RoomServers }

import { TransientRetry, type CloudflareExtensionKit, type ServerEnd, type SqlStore } from 'telefunc/__internal'
import { cellSelection } from '../backend/contract.js'
import { getRoomPlane } from '../backend/plane.js'
import { publicHead } from '../backend/semantics.js'
import type { RoomIncarnation } from '../server/common/protocol.js'
import { reportRoomError } from '../server/common/reportRoomError.js'
import { DEMAND_LANE, encodeDemandPage, openConfig } from '../server/lanes/lanes.js'
import {
  LEASE_CELL_PREFIX,
  lastIdOfCellKey,
  leaseMemberCellPrefix,
  leaseViewCellPrefix,
} from '../server/store/cells.js'
import { removeLeases } from '../server/store/lease.js'
import { serverOfLease } from '../server/store/RoomLease.js'
import { hasCell, readListedRoomId, readLiveHead, storedCells } from './storage.js'

/** How long the servers of a room whose object starts again have to connect again. */
const RECONNECT_MS = 5_000

type RoomServersOptions = Pick<CloudflareExtensionKit, 'servers' | 'isHere'> & { sql: SqlStore }

/** Who is gone of the servers that host people or pages in a room, found out by its
 *  authority: a server is there while its connection is. What a server hosted is under its
 *  leases, whose ids name it, so no list of servers is kept beside them. */
class RoomServers {
  private readonly sql: SqlStore
  private readonly servers: RoomServersOptions['servers']
  private readonly isHere: RoomServersOptions['isHere']

  constructor({ sql, servers, isHere }: RoomServersOptions) {
    this.sql = sql
    this.servers = servers
    this.isHere = isHere
  }

  async ended(server: string, end: ServerEnd): Promise<void> {
    if (end === 'broke') await this.removeIfGone(server)
    else await this.remove(server, end)
  }

  /** Removes what the servers that didn't connect again in time hosted, where they are gone. */
  async askMissing(): Promise<void> {
    await new Promise((resolve) => setTimeout(resolve, RECONNECT_MS))
    await Promise.all(this.missing().map((server) => this.removeIfGone(server)))
  }

  /** The servers that host something here and have no connection. */
  missing(): string[] {
    const room = this.openRoom()
    if (room === null) return []
    const hosting = this.hostingLeases(room.inc).map(serverOfLease)
    return [...new Set(hosting)].filter((server) => !this.servers.hasServer(server))
  }

  /** A broken connection doesn't tell that its server is gone, so the server's object is
   *  asked. One that is still there connects again by itself. */
  private async removeIfGone(server: string): Promise<void> {
    const retry = new TransientRetry()
    for (;;) {
      try {
        if (!(await this.isHere(server))) await this.remove(server, 'gone')
        return
      } catch (error) {
        const delay = retry.delayAfter(error)
        // Its leases lapse, or the next run of this object asks again.
        if (delay === null) return reportRoomError(error)
        await new Promise((resolve) => setTimeout(resolve, delay))
      }
    }
  }

  private async remove(server: string, end: ServerEnd): Promise<void> {
    const room = this.openRoom()
    if (room === null) return
    if (end === 'gone') await dropDemand(room, server)
    const ids = this.hostingLeases(room.inc).filter((id) => serverOfLease(id) === server)
    if (ids.length === 0) return
    await getRoomPlane().call((store) => removeLeases(store, room, { ids, gone: true }))
  }

  /** The leases that host a member or a page's view, by id. */
  private hostingLeases(inc: string): string[] {
    const leases = storedCells(this.sql, inc, cellSelection({ prefix: LEASE_CELL_PREFIX }), Date.now())
    const ids = [...leases.cells.keys(), ...leases.lapsed].map(lastIdOfCellKey)
    return [...new Set(ids)].filter(
      (id) => hasCell(this.sql, inc, leaseMemberCellPrefix(id)) || hasCell(this.sql, inc, leaseViewCellPrefix(id)),
    )
  }

  private openRoom(): RoomIncarnation | null {
    const id = readListedRoomId(this.sql)
    const head = readLiveHead(this.sql, Date.now())
    if (id === null || head === null) return null
    const config = openConfig(publicHead(head, head.config))
    if (config === null) return null
    return { id, inc: config.inc, hold: config.hold }
  }
}

/** The others drop what the server told them it receives, as if it told all of it again
 *  and that was nothing. */
async function dropDemand({ id: roomId, inc }: RoomIncarnation, server: string): Promise<void> {
  const nothing = [{ kind: 'again', again: true } as const, { kind: 'again', again: false } as const]
  const page = encodeDemandPage({ __r: 'demand', instance: server, page: 0, wants: nothing })
  await getRoomPlane().direct.commitLane({ roomId, inc, lane: DEMAND_LANE }, page)
}
