export { PostgresRoomDriver }

import type {
  CellCounter,
  CellsExchange,
  CellsExchangeResult,
  CellSelector,
  CellsBeside,
  CellsRead,
  CheckIn,
  CheckedIn,
  CommitAccepted,
  CommitOptions,
  CommitResult,
  CommitTarget,
  DirectoryEntry,
  DirectoryPage,
  ExpiringCellsRead,
  HeadExchangeResult,
  HeadExpectation,
  HeadNext,
  JoinOperationOptions,
  LaneId,
  OperationArgs,
  OperationName,
  OperationOf,
  OperationOptions,
  OperationResult,
  OperationValue,
  OperationWrites,
  RetainedFrame,
  RetainedOf,
  RoomDriver,
  RoomHead,
  RoomPlaneKit,
  RoomSubscriptionSource,
  StaleIncarnation,
  SteppedMessage,
} from '@telefunc/room/backend'
import { ChannelOverflowError, markHandled, type BackendReceiver, type DriverAttempt } from 'telefunc/__internal'
import type { PostgresBackend } from './PostgresBackend.js'
import { MAX_BYTES } from './Sends.js'
import { channel } from './Subscriptions.js'
import { readCells } from './roomSchema.js'

type Head = Omit<RoomHead, 'config'> & { config: string }
type Cell = { key: string; version: string; bytes: string; lapsed: boolean; beside: { target: string | null } | null }
type Applied = { kind: 'done'; counters: Record<string, CellCounter>; commit?: CommitAccepted }
type Result = Applied | { kind: 'conflict' } | StaleIncarnation
type Checked = {
  head: Head
  now: number
  controlSeq: number
  kept: boolean
  cells: [string, string][]
  lapsed: string[]
}

function encode(bytes: Uint8Array): string {
  return Buffer.from(bytes).toString('base64')
}

function decode(bytes: string): Uint8Array {
  return new Uint8Array(Buffer.from(bytes, 'base64'))
}

function headOf(head: Head): RoomHead {
  return { ...head, config: decode(head.config) }
}

function endChannel(room: string, inc: string): string {
  return channel('end', room, inc)
}

class PostgresRoomDriver implements RoomDriver {
  readonly checkInMs = 10_000
  readonly maxMessageBytes = MAX_BYTES
  readonly signs: NonNullable<RoomDriver['signs']>
  private readonly operations
  private readonly connection
  private readonly stepped = new Map<string, Promise<unknown>>()

  constructor(
    private readonly backend: PostgresBackend,
    private readonly kit: RoomPlaneKit,
  ) {
    this.connection = backend.connection
    this.operations = new kit.PlannedOperations(this, this.apply.bind(this))
    this.signs = new kit.SignRounds(async ({ own, signMs, servers }) => {
      const statement = `
        with showing as (
          insert into telefunc.signs select $1::uuid, telefunc.milliseconds() + $2::bigint where $1 is not null
          on conflict (server) do update set until = excluded.until
        )
        select array_to_json(array(select server from telefunc.signs where until > telefunc.milliseconds()
          and server in (select jsonb_array_elements_text($3::text::jsonb)::uuid))) as value`
      const there = await this.connection.query<string[]>(statement, [own, String(signMs), JSON.stringify(servers)])
      this.connection.collectLater()
      return new Set(there)
    })
  }

  async readHead(roomId: string): Promise<RoomHead | null> {
    const head = await this.connection.query<Head | null>(
      'select telefunc.head_at($1, telefunc.milliseconds()) as value',
      [encodeURIComponent(roomId)],
    )
    if (!head) return null
    return headOf(head)
  }

  async compareExchangeHead(roomId: string, expected: HeadExpectation, next: HeadNext): Promise<HeadExchangeResult> {
    const room = encodeURIComponent(roomId)
    const head = { ...next.head, config: encode(next.head.config) }
    const route = endChannel(room, head.currentInc ?? '')
    const result = await this.connection.query<
      { kind: 'committed'; head: Head } | { kind: 'conflict'; current: Head | null }
    >(
      'select telefunc.exchange_head($1, $2::text::jsonb, $3::text::jsonb, $4) as value',
      [room, JSON.stringify(expected), JSON.stringify({ ...next, head }), route],
      true,
    )
    if (result.kind === 'conflict') return { kind: 'conflict', current: result.current && headOf(result.current) }
    if (next.ttlMs !== undefined) this.connection.collectLater(next.ttlMs)
    return { kind: 'committed', head: headOf(result.head) }
  }

  async checkIn(roomId: string, inc: string, request: CheckIn): Promise<CheckedIn> {
    const keep = request.keep && { ...request.keep, bytes: encode(request.keep.bytes) }
    const result = await this.connection.query<(Checked & { kind: 'checked-in' }) | StaleIncarnation>(
      'select telefunc.check_in($1, $2, $3::text::jsonb) as value',
      [encodeURIComponent(roomId), inc, JSON.stringify({ ...request, keep })],
      true,
    )
    if (result.kind === 'stale-incarnation') return result
    const cells = new Map(result.cells.map(([key, bytes]) => [key, decode(bytes)]))
    return { ...result, head: headOf(result.head), cells, lapsed: new Set(result.lapsed) }
  }

  async readCells(roomId: string, inc: string, sel: CellSelector): Promise<CellsRead> {
    return this.read(roomId, inc, sel)
  }

  private async read(
    roomId: string,
    inc: string,
    selection: {
      keys?: readonly string[]
      prefix?: string
      beside?: CellsBeside
      after?: string
      limit?: number
      expiring?: true
    },
  ): Promise<CellsRead> {
    const result = await this.connection.query<{ now: number; cells: Cell[] } | null>(readCells, [
      encodeURIComponent(roomId),
      inc,
      JSON.stringify(selection),
    ])
    if (!result) return { kind: 'stale-incarnation' }
    const cells = new Map<string, Uint8Array>()
    const versions = new Map<string, string>()
    const lapsed = new Set<string>()
    const beside = new Map<string, Uint8Array | null>()
    for (const cell of result.cells) {
      cells.set(cell.key, decode(cell.bytes))
      versions.set(cell.key, cell.version)
      if (cell.lapsed) lapsed.add(cell.key)
      if (cell.beside) {
        const { target } = cell.beside
        if (target === null) beside.set(cell.key, null)
        else beside.set(cell.key, decode(target))
      }
    }
    const read = { kind: 'read', now: result.now, cells, versions, lapsed } as const
    if (selection.beside) return { ...read, beside }
    return read
  }

  async *readCellPages(roomId: string, inc: string, prefix: string, beside?: CellsBeside): AsyncGenerator<CellsRead> {
    const limit = this.kit.CELL_PAGE_SIZE
    let after: string | undefined
    do {
      const page = await this.read(roomId, inc, { prefix, beside, after, limit })
      yield page
      if (page.kind !== 'read' || page.cells.size < limit) return
      after = [...page.cells.keys()].at(-1)
    } while (after !== undefined)
  }

  async readExpiringCells(roomId: string, inc: string, keys: readonly string[]): Promise<ExpiringCellsRead> {
    const read = await this.read(roomId, inc, { keys, expiring: true })
    if (read.kind === 'stale-incarnation') return read
    return { kind: 'read', cells: read.cells }
  }

  async compareExchangeCells(roomId: string, inc: string, exchange: CellsExchange): Promise<CellsExchangeResult> {
    const result = await this.change(roomId, inc, exchange)
    if (result.kind !== 'done') return result
    return { kind: 'committed', counters: result.counters }
  }

  runOperation<N extends OperationName>(
    roomId: string,
    inc: string,
    operation: OperationOf<N>,
    args: OperationArgs[N],
    options?: OperationOptions,
  ): Promise<OperationResult<OperationValue[N]>> {
    return this.operations.run(roomId, inc, operation, args, options)
  }

  runJoin(
    roomId: string,
    inc: string,
    join: OperationOf<'join'>,
    args: OperationArgs['join'],
    options: JoinOperationOptions,
  ) {
    return this.operations.run(roomId, inc, join, args, options)
  }

  private async apply(roomId: string, inc: string, writes: OperationWrites, reads: ReadonlyMap<string, string>) {
    const expect = Array.from(reads, ([key, version]) => ({ key, version: version || null }))
    const { commit, expiring, ...changes } = writes
    const plan = { ...changes, expect, expiring: expiring.map((cell) => ({ ...cell, bytes: encode(cell.bytes) })) }
    if (!commit) return this.change(roomId, inc, plan)
    this.assertCommittable(this.kit.OPERATION_COMMIT_LANE, commit)
    const route = this.route({ roomId, inc, lane: this.kit.OPERATION_COMMIT_LANE })
    await Promise.all(this.backend.subscriptions.beforeSend(new Set(route.channels)))
    const frame = { ...route, payload: encode(commit), keep: 0 }
    return this.backend.subscriptions.handoff(route.name, (token) =>
      this.change(roomId, inc, { ...plan, commit: { ...frame, token } }),
    )
  }

  private async change(roomId: string, inc: string, plan: CellsExchange & { commit?: object }) {
    const mutations = plan.mutations.map(({ bytes, ...cell }) => ({ ...cell, bytes: bytes && encode(bytes) }))
    const result = await this.connection.query<Result>(
      'select telefunc.apply($1, $2, $3::text::jsonb) as value',
      [encodeURIComponent(roomId), inc, JSON.stringify({ ...plan, mutations })],
      true,
    )
    if (result.kind !== 'done') return result
    this.connection.collectLater()
    return { ...result, counters: new Map(Object.entries(result.counters)) }
  }

  private route({ roomId, inc, lane }: RoomSubscriptionSource, options: CommitOptions = {}) {
    const room = encodeURIComponent(roomId)
    const key = this.kit.encodeLaneKey(lane)
    const name = channel(room, inc, key)
    const channels = [name]
    let member: string | undefined
    let track: string | undefined
    if (lane.kind === 'binary' || lane.kind === 'inbox') member = lane.member
    if (lane.kind === 'binary') {
      track = lane.track
      channels.push(channel(room, inc, this.kit.everyTrackLaneKey(lane.member)))
      channels.push(channel(room, inc, this.kit.everyMemberLaneKey(track)))
    }
    return {
      ...options,
      kind: 'room' as const,
      name,
      channels,
      room,
      inc,
      lane: key,
      member,
      track,
      lossy: options.lossy === true,
    }
  }

  async commitLane(target: CommitTarget, payload: Uint8Array, opts?: CommitOptions): Promise<CommitResult> {
    this.assertCommittable(target.lane, payload)
    const route = this.route(target, opts)
    const reliable = this.kit.isMessageLane(target.lane) && !opts?.lossy
    if (target.lane.kind !== 'inbox' && target.lane.kind !== 'control') {
      return this.backend.sends.send(route, payload, reliable)
    }
    return this.backend.subscriptions.handoff(route.name, (token) =>
      this.backend.sends.send({ ...route, token }, payload, reliable),
    )
  }

  assertCommittable(_lane: LaneId, payload: Uint8Array): void {
    if (payload.byteLength > MAX_BYTES) throw new ChannelOverflowError(`A Postgres message exceeds ${MAX_BYTES} bytes.`)
  }

  async relay(roomId: string, inc: string, payload: Uint8Array): Promise<void> {
    const route = this.route({ roomId, inc, lane: { kind: 'presence' } }, { lossy: true })
    await this.backend.sends.send(route, payload, false)
  }

  async sendAfterStep<Done, Sent>(roomId: string, message: SteppedMessage<Done, Sent>): Promise<Sent> {
    const before = this.stepped.get(roomId)
    const step = this.backend.sends.step(message)
    const sending = Promise.all([before, step]).then(([, done]) => ({ sent: markHandled(message.send(done)) }))
    const started = Promise.allSettled([before, sending])
    this.stepped.set(roomId, started)
    await started
    if (this.stepped.get(roomId) === started) this.stepped.delete(roomId)
    return (await sending).sent
  }

  subscribe(source: RoomSubscriptionSource, receiver: BackendReceiver, holder: string): DriverAttempt {
    const { roomId, inc, lane } = source
    const route = this.route(source)
    return this.backend.subscriptions.subscribe(
      {
        kind: route.kind,
        channel: route.name,
        end: endChannel(route.room, inc),
        reportGap: () => this.kit.reportLaneLost(roomId, lane, 'Postgres no longer has the missed messages.'),
      },
      receiver,
      holder,
    )
  }

  readLaneOrder(roomId: string, inc: string, lane: LaneId): Promise<{ seq: number } | null> {
    return this.connection.query(
      `
      select (select json_build_object('seq', seq) from telefunc.lanes
        where name = $3 and telefunc.head_at($1, telefunc.milliseconds())->>'currentInc' = $2) as value`,
      [encodeURIComponent(roomId), inc, this.route({ roomId, inc, lane }).name],
    )
  }

  async readRetained(roomId: string, inc: string, lane: LaneId): Promise<RetainedFrame | null> {
    const frame = await this.connection.query<{ seq: number; timestamp: number; payload: string } | null>(
      `
      select (select retained from telefunc.lanes
        where name = $3 and telefunc.head_at($1, telefunc.milliseconds())->>'currentInc' = $2) as value`,
      [encodeURIComponent(roomId), inc, this.route({ roomId, inc, lane }).name],
    )
    if (!frame) return null
    return { seq: frame.seq, timestamp: frame.timestamp, payload: decode(frame.payload) }
  }

  async listRetained(roomId: string, inc: string, of?: RetainedOf): Promise<LaneId[]> {
    const args = [encodeURIComponent(roomId), inc]
    let filter = ''
    if (of) {
      const selection = this.kit.retainedSelection(of)
      if (selection.kind === 'binary-all') {
        filter = 'and member = $3 and track is not null'
        args.push(selection.member)
      } else {
        filter = 'and track = $3'
        args.push(selection.track)
      }
    }
    const keys = await this.connection.query<string[]>(
      `
      select array_to_json(array(select lane from telefunc.lanes where inc = $2 and retained is not null
        and telefunc.head_at($1, telefunc.milliseconds())->>'currentInc' = $2 ${filter})) as value`,
      args,
    )
    return keys.map(this.kit.decodeLaneKey)
  }

  async dropIncarnation(roomId: string, inc: string): Promise<void> {
    const room = encodeURIComponent(roomId)
    await this.connection.query(
      'select telefunc.drop_incarnation($1, $2, $3)',
      [room, inc, endChannel(room, inc)],
      true,
    )
  }

  async directoryPut(roomId: string, incTag: string, checkAt: number, minDelayMs: number): Promise<void> {
    await this.connection.query(
      `
      insert into telefunc.directory(room, tag, check_at) values ($1, $2,
        case when $3::text <> 'Infinity' then greatest($3::text::bigint, telefunc.milliseconds() + $4::bigint) end)
      on conflict (room) do update set tag = excluded.tag, version = excluded.version, check_at = excluded.check_at`,
      [encodeURIComponent(roomId), incTag, String(checkAt), String(minDelayMs)],
      true,
    )
  }

  async directoryDelete(roomId: string, version: string): Promise<void> {
    await this.connection.query(
      'delete from telefunc.directory where room = $1 and version = $2',
      [encodeURIComponent(roomId), version],
      true,
    )
  }

  async directoryGet(roomId: string): Promise<Omit<DirectoryEntry, 'roomId'> | undefined> {
    return this.connection.query(
      `
      select json_build_object('incTag', tag, 'version', version) as value from telefunc.directory where room = $1`,
      [encodeURIComponent(roomId)],
    )
  }

  async directoryList(prefix: string, cursor?: string): Promise<DirectoryPage> {
    const limit = this.kit.DIRECTORY_PAGE_SIZE
    const entries = await this.entries(
      `
      where starts_with(room, $1) and ($2::text is null or room > $2)
      order by room limit ${limit + 1}`,
      [encodeURIComponent(prefix), cursor ?? null],
    )
    if (entries.length <= limit) return { entries }
    entries.pop()
    return { entries, cursor: encodeURIComponent(entries[limit - 1]?.roomId ?? '') }
  }

  directoryDue(): Promise<DirectoryEntry[]> {
    return this.entries(
      `
      where check_at <= telefunc.milliseconds() order by check_at limit ${this.kit.DIRECTORY_PAGE_SIZE}`,
      [],
    )
  }

  private async entries(filter: string, args: (string | null)[]): Promise<DirectoryEntry[]> {
    const entries = await this.connection.query<DirectoryEntry[]>(
      `
      select array_to_json(array(select json_build_object('roomId', room, 'incTag', tag, 'version', version)
        from telefunc.directory ${filter})) as value`,
      args,
    )
    return entries.map((entry) => ({ ...entry, roomId: decodeURIComponent(entry.roomId) }))
  }
}
