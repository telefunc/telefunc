export { openLife, isLifeId }
export type { Life, StoredCells }

// The life of something that servers share, from the first server that opens it until it is ended: a room's stored
// state without its people, so nothing here joins, listens or beats. A package keeps what it knows of the life in the
// life's cells.

import { assertIsNotBrowser } from '../utils/assertIsNotBrowser.js'
import { getRoomPlane } from '../backend/plane.js'
import type { CellSelector, CellsExchange, CellsExchangeResult, CellsRead, RoomHead } from '../backend/contract.js'
import { openHead, replacing } from './createRoom.js'
import { cleanupFinalizedIncarnation } from './lifecycle/close.js'
import { ROOM_TOMBSTONE_TTL_MS } from './common/constants.js'
import type { RoomConfigRecord } from './common/protocol.js'
import { configFromHead, encodeRoomRecord } from './lanes/lanes.js'
import { listRoom, sweepLapsedRoomsSoon } from './store/directory.js'
import { EXCHANGE_CONFLICT, retryCompareExchange } from './store/retryCompareExchange.js'
assertIsNotBrowser()

/** Keeps lives apart from the rooms of an app, which `Room.list()` lists. */
const LIFE_PREFIX = '__telefunc_life__:'
/** How long the store keeps a life that nobody ends, as its servers crashed. */
const LIFE_KEPT_MS = 30 * 24 * 60 * 60 * 1000
/** Has the sweep of lapsed rooms drop a lapsed life too. */
const LIFE_HOLD = { emptyTimeout: LIFE_KEPT_MS, departureTimeout: LIFE_KEPT_MS }

type StoredCells = Extract<CellsRead, { kind: 'read' }>

function isLifeId(roomId: string): boolean {
  return roomId.startsWith(LIFE_PREFIX)
}

class Life {
  constructor(
    private readonly id: string,
    private readonly inc: string,
    /** Whether the life before was closed, less than a minute before this one began. */
    readonly followsClose: boolean,
  ) {}

  /** The cells `selector` selects, or `null` once the life is over. */
  async read(selector: CellSelector): Promise<StoredCells | null> {
    const read = await getRoomPlane().direct.reads.readCells(this.id, this.inc, selector)
    if (read.kind !== 'read') return null
    return read
  }

  async exchange(exchange: CellsExchange): Promise<CellsExchangeResult['kind']> {
    const { kind } = await getRoomPlane().direct.compareExchangeCells(this.id, this.inc, exchange)
    return kind
  }

  /** Ends it, with its cells. The store remembers for a minute whether it was closed. */
  async end({ isClosed }: { isClosed: boolean }): Promise<void> {
    const { direct } = getRoomPlane()
    await retryCompareExchange(async () => {
      const head = await direct.reads.readHead(this.id)
      if (head?.currentInc !== this.inc) return
      const config = encodeRoomRecord(lifeConfig(this.inc, isClosed))
      const result = await direct.compareExchangeHead(this.id, replacing(head), {
        head: { rev: crypto.randomUUID(), currentInc: null, state: 'closed', config },
        ttlMs: ROOM_TOMBSTONE_TTL_MS,
      })
      if (result.kind === 'conflict') return EXCHANGE_CONFLICT
      await cleanupFinalizedIncarnation(direct, this.id, result.head)
    })
  }

  /** Whether it is over because it was closed, as far as the store still knows. */
  async wasClosed(): Promise<boolean> {
    return wasClosed(await getRoomPlane().direct.reads.readHead(this.id))
  }
}

/** The life of `name`: the one under way, or a new one. */
async function openLife(name: string): Promise<Life> {
  const id = LIFE_PREFIX + name
  const { direct } = getRoomPlane()
  return await retryCompareExchange(async () => {
    const head = await direct.reads.readHead(id)
    const followsClose = wasClosed(head)
    if (head?.currentInc) return new Life(id, head.currentInc, followsClose)
    const inc = crypto.randomUUID()
    const created = await direct.compareExchangeHead(id, replacing(head), {
      head: openHead(lifeConfig(inc, followsClose)),
      ttlMs: LIFE_KEPT_MS,
    })
    if (created.kind === 'conflict') return EXCHANGE_CONFLICT
    await listRoom(direct, { id, inc, hold: LIFE_HOLD }, created.head.expiresAt)
    sweepLapsedRoomsSoon()
    return new Life(id, inc, followsClose)
  })
}

/** `wasClosed`: whether the last life that ended was closed. The next one carries it on, for all who open it. */
function lifeConfig(inc: string, wasClosed: boolean): RoomConfigRecord {
  return { meta: { wasClosed }, inc, hold: LIFE_HOLD }
}

function wasClosed(head: RoomHead | null): boolean {
  if (!head) return false
  return configFromHead(head).meta.wasClosed === true
}
