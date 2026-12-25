export {
  LEASE_CALL_DEADLINE_MS,
  LEASE_RENEW_EVERY_MS,
  LEASE_TTL_MS,
  HolderGrants,
  Leases,
  renewsAfterPause,
  leaseRegistered,
}
export type { LeaseOrder, LeaseRegistered, LeaseRemoved, LeaseRenewed }

import { createDeferred } from '../../../utils/createDeferred.js'
import { hasProp } from '../../../utils/hasProp.js'
import type { MemberPlacement } from './extensions.js'
import { integerColumn, nullableIntegerColumn, textColumn, type SqlStore } from './sqlStorage.js'
import { CallNotSent, CallTimedOut, CLOUDFLARE_RETRY_WINDOW_MS, isOverloaded, isRetryable } from './transientRetry.js'

// A Durable Object's leases at an authority (a Room route, a Broadcast presence): one row
// per scope and holder DO. A call can reach the authority any time after it was sent, so
// the authority tells a late write from a current one by a grant it issued to the holder,
// never by a time. Each register and removal carries the holder's grant and its own
// sequence number. Writes under an expired grant or before the row's latest order leave
// the lease alone. A register with the exact order of its row repeats the original
// answer. Delivery lapses after 90 seconds without activity in this run, and a lapse is
// stored once seen, so a later run keeps it. A run gives each lease 90 seconds from its
// start, which it stores once it delivers to a holder it hasn't heard from: a holder that
// is gone lapses however often the authority hibernates, and a renewal that wakes it writes
// at most its checkpoint. The holder and its rows can be reclaimed when its grant and every
// durable checkpoint have expired.

const LEASE_TTL_MS = 90_000
const LEASE_RENEW_EVERY_MS = LEASE_TTL_MS / 3
/** How long a registration's or removal's call is waited for, as long as
 *  Cloudflare's runtime retries one itself. */
const LEASE_CALL_DEADLINE_MS = CLOUDFLARE_RETRY_WINDOW_MS

/** Whether a renewal that failed with `error` was only kept from being sent
 *  by its target's overload pause, while its lease, last confirmed at
 *  `confirmedAt` by this side's clock, still lasts: it is made again once
 *  the pause ends, and nothing is lost. */
function renewsAfterPause(error: unknown, confirmedAt: number): boolean {
  return error instanceof CallNotSent && error.reason === 'paused' && Date.now() - confirmedAt < LEASE_TTL_MS
}

const LEASE_SCHEMA = `
  CREATE TABLE IF NOT EXISTS telefunc_lease_grant (id INTEGER PRIMARY KEY CHECK (id = 0), last INTEGER NOT NULL);
  CREATE TABLE IF NOT EXISTS telefunc_lease_holder
    (holder TEXT PRIMARY KEY, grant_id INTEGER NOT NULL, active_at INTEGER NOT NULL) WITHOUT ROWID;
  CREATE TABLE IF NOT EXISTS telefunc_lease
    (scope TEXT NOT NULL, holder TEXT NOT NULL, lease TEXT NOT NULL, grant_id INTEGER NOT NULL, seq INTEGER NOT NULL,
     bucket TEXT NOT NULL, expires_at INTEGER NOT NULL, PRIMARY KEY (scope, holder)) WITHOUT ROWID;
  CREATE INDEX IF NOT EXISTS telefunc_lease_by_holder ON telefunc_lease(holder);
`

const CHECKPOINT_MS = 3_600_000

/** Where a write stands among its holder's writes: the grant its authority issued to the
 *  holder, then the holder's sequence number. */
type LeaseOrder = { grant: number; seq: number }
/** A holder DO's lease on a scope. */
type HeldLease = { scope: string; holder: string; lease: string }
/** A held lease whose deliveries go to the holder in `bucket`. */
type Lease = HeldLease & { bucket: string }
/** `stale`: a later write of the holder on the scope came first. `regrant`:
 *  the holder's grant is not that one. */
type LeaseRegistered = 'registered' | 'stale' | 'regrant'
/** `repeated`: this register reached the authority before, and is the row's latest write. */
type LeaseWritten = LeaseRegistered | 'repeated'

/** What a register's caller is answered: one that came before, as it was. */
function leaseRegistered(written: LeaseWritten): LeaseRegistered {
  if (written === 'repeated') return 'registered'
  return written
}
type LeaseRenewed = 'renewed' | 'lapsed'
/** `regrant`: the holder's grant is not that one, so nothing was removed. */
type LeaseRemoved = 'removed' | 'regrant'

type Fence = LeaseOrder & { lease: string }

/** Durable membership and fences, with liveness and recipient sets held in memory for this run. */
class Leases {
  private readonly heardAt = new Map<string, number>()
  private readonly recipients = new Map<string, { until: number; values: MemberPlacement[] }>()

  constructor(
    private readonly sql: SqlStore,
    private readonly startedAt = Date.now(),
  ) {
    sql.exec(LEASE_SCHEMA)
  }

  /** A new grant ends the holder's earlier one. Called inside a transaction. */
  grant(holder: string, now: number): number {
    const last = integerColumn(
      this.sql
        .exec(
          'INSERT INTO telefunc_lease_grant (id, last) VALUES (0, 1) ' +
            'ON CONFLICT (id) DO UPDATE SET last = last + 1 RETURNING last',
        )
        .one(),
      'last',
    )
    this.sql.exec(
      'INSERT OR REPLACE INTO telefunc_lease_holder (holder, grant_id, active_at) VALUES (?, ?, ?)',
      holder,
      last,
      now,
    )
    return last
  }

  /** Called inside a transaction, which may also write the room state that needs this lease. */
  register({ lease: held, order, now }: { lease: Lease; order: LeaseOrder; now: number }): LeaseWritten {
    const { scope, holder, lease, bucket } = held
    if (!this.isCurrentGrant(holder, order.grant, now)) return 'regrant'
    const fence = this.readFence(scope, holder)
    if (fence !== null && isSame(order, lease, fence)) return 'repeated'
    if (fence !== null && !isAfter(order, fence)) return 'stale'
    this.sql.exec(
      'INSERT OR REPLACE INTO telefunc_lease (scope, holder, lease, grant_id, seq, bucket, expires_at) ' +
        'VALUES (?, ?, ?, ?, ?, ?, ?)',
      scope,
      holder,
      lease,
      order.grant,
      order.seq,
      bucket,
      now + CHECKPOINT_MS,
    )
    this.recipients.clear()
    return 'registered'
  }

  /** A lapsed lease stays lapsed until its holder registers it again. */
  renew({ lease: held, now }: { lease: HeldLease; now: number }): LeaseRenewed {
    const { scope, holder, lease } = held
    const row = this.sql
      .exec('SELECT expires_at FROM telefunc_lease WHERE scope = ? AND holder = ? AND lease = ?', scope, holder, lease)
      .toArray()[0]
    if (row === undefined) return 'lapsed'
    const checkpoint = integerColumn(row, 'expires_at')
    const expiresAt = this.expiresAt(lease, checkpoint)
    if (now >= expiresAt) {
      if (checkpoint > expiresAt) this.storeDeadline(scope, holder, lease, expiresAt)
      return 'lapsed'
    }
    if (checkpoint - now < CHECKPOINT_MS / 2) {
      this.sql.exec(
        'UPDATE telefunc_lease SET expires_at = ? WHERE scope = ? AND holder = ?',
        now + CHECKPOINT_MS,
        scope,
        holder,
      )
    }
    this.heardAt.set(lease, now)
    return 'renewed'
  }

  /** Ends only this lease and fences off earlier writes, even if its register has not arrived. */
  remove({ lease: held, order, now }: { lease: HeldLease; order: LeaseOrder; now: number }): LeaseRemoved {
    const { scope, holder, lease } = held
    if (!this.isCurrentGrant(holder, order.grant, now)) return 'regrant'
    const fence = this.readFence(scope, holder)
    if (fence === null) {
      this.sql.exec(
        'INSERT INTO telefunc_lease (scope, holder, lease, grant_id, seq, bucket, expires_at) ' +
          'VALUES (?, ?, ?, ?, ?, ?, 0)',
        scope,
        holder,
        lease,
        order.grant,
        order.seq,
        '',
      )
    } else if (isAfter(order, fence)) {
      this.sql.exec(
        'UPDATE telefunc_lease SET grant_id = ?, seq = ?, ' +
          'expires_at = CASE WHEN lease = ? THEN 0 ELSE expires_at END WHERE scope = ? AND holder = ?',
        order.grant,
        order.seq,
        lease,
        scope,
        holder,
      )
    }
    this.recipients.clear()
    return 'removed'
  }

  /** The holder of each unexpired lease on `scopes`, with its bucket. */
  live(scopes: readonly string[], now: number): MemberPlacement[] {
    const key = JSON.stringify(scopes)
    const cached = this.recipients.get(key)
    if (cached !== undefined && now < cached.until) return cached.values
    const placeholders = scopes.map(() => '?').join(', ')
    const rows = this.sql
      .exec(
        'SELECT scope, holder, bucket, lease, expires_at FROM telefunc_lease ' +
          `WHERE scope IN (${placeholders}) AND expires_at > ?`,
        ...scopes,
        now,
      )
      .toArray()
    const values: MemberPlacement[] = []
    let until = Infinity
    for (const row of rows) {
      const lease = textColumn(row, 'lease')
      const holder = textColumn(row, 'holder')
      const checkpoint = integerColumn(row, 'expires_at')
      const expiresAt = this.expiresAt(lease, checkpoint)
      const lapsed = now >= expiresAt
      if (lapsed || (expiresAt < checkpoint && this.lastHeardAt(lease, checkpoint) < this.startedAt)) {
        this.storeDeadline(textColumn(row, 'scope'), holder, lease, expiresAt)
      }
      if (lapsed) continue
      until = Math.min(until, expiresAt)
      values.push({ member: holder, bucket: textColumn(row, 'bucket') })
    }
    this.recipients.set(key, { until, values })
    return values
  }

  /** Reclaims fences once neither a grant nor a durable lease checkpoint can still be current. */
  sweep(now: number): void {
    const idle = this.sql
      .exec(
        'SELECT holder FROM telefunc_lease_holder h WHERE active_at <= ? AND NOT EXISTS ' +
          '(SELECT 1 FROM telefunc_lease l WHERE l.holder = h.holder AND l.expires_at > ?)',
        now - LEASE_TTL_MS,
        now,
      )
      .toArray()
    for (const row of idle) {
      const holder = textColumn(row, 'holder')
      this.sql.exec('DELETE FROM telefunc_lease WHERE holder = ?', holder)
      this.sql.exec('DELETE FROM telefunc_lease_holder WHERE holder = ?', holder)
    }
    for (const [lease, heardAt] of this.heardAt) {
      if (now >= heardAt + LEASE_TTL_MS) this.heardAt.delete(lease)
    }
    this.recipients.clear()
  }

  nextSweep(now: number): number | null {
    const next = nullableIntegerColumn(
      this.sql
        .exec(
          'SELECT MIN(MAX(active_at + ?, COALESCE((SELECT MAX(expires_at) FROM telefunc_lease l ' +
            'WHERE l.holder = h.holder), 0))) AS deadline FROM telefunc_lease_holder h',
          LEASE_TTL_MS,
        )
        .one(),
      'deadline',
    )
    if (next === null) return null
    return Math.max(now, next)
  }

  drop(prefix: string): void {
    this.sql.exec('DELETE FROM telefunc_lease WHERE substr(scope, 1, length(?)) = ?', prefix, prefix)
    this.recipients.clear()
  }

  /** A lapse this run saw, and maybe skipped a delivery for, outlasts it, and so does the
   *  deadline of a holder it delivered to unheard: the next run reads the exact one. */
  private storeDeadline(scope: string, holder: string, lease: string, expiresAt: number): void {
    this.sql.exec(
      'UPDATE telefunc_lease SET expires_at = ? WHERE scope = ? AND holder = ? AND lease = ?',
      expiresAt,
      scope,
      holder,
      lease,
    )
  }

  private expiresAt(lease: string, checkpoint: number): number {
    const activeAt = Math.max(this.lastHeardAt(lease, checkpoint), this.startedAt)
    return Math.min(checkpoint, activeAt + LEASE_TTL_MS)
  }

  /** The holder's latest activity known here: a checkpoint also records when it was written. */
  private lastHeardAt(lease: string, checkpoint: number): number {
    return Math.max(this.heardAt.get(lease) ?? -Infinity, checkpoint - CHECKPOINT_MS)
  }

  /** A fenced write can count as activity while its holder or any of its checkpoints
   *  still holds. */
  private isCurrentGrant(holder: string, grant: number, now: number): boolean {
    return (
      this.sql.exec(
        'UPDATE telefunc_lease_holder SET active_at = ? WHERE holder = ? AND grant_id = ? ' +
          'AND (active_at > ? OR EXISTS (SELECT 1 FROM telefunc_lease l ' +
          'WHERE l.holder = telefunc_lease_holder.holder AND l.expires_at > ?))',
        now,
        holder,
        grant,
        now - LEASE_TTL_MS,
        now,
      ).rowsWritten > 0
    )
  }

  private readFence(scope: string, holder: string): Fence | null {
    const row = this.sql
      .exec('SELECT lease, grant_id, seq FROM telefunc_lease WHERE scope = ? AND holder = ?', scope, holder)
      .toArray()[0]
    if (row === undefined) return null
    return {
      lease: textColumn(row, 'lease'),
      grant: integerColumn(row, 'grant_id'),
      seq: integerColumn(row, 'seq'),
    }
  }
}

function isSame(order: LeaseOrder, lease: string, fence: Fence): boolean {
  return order.grant === fence.grant && order.seq === fence.seq && lease === fence.lease
}

function isAfter(order: LeaseOrder, fence: Fence): boolean {
  return order.grant > fence.grant || (order.grant === fence.grant && order.seq > fence.seq)
}

const REGRANTS = 2
const REMOVE_RETRY_MIN_MS = 100
const REMOVE_RETRY_MAX_MS = 5_000

/** How long after a call the authority counted, from before it was sent, its holder's
 *  grant there surely still holds: the authority drops a holder only once it counted
 *  nothing of it for `LEASE_TTL_MS`, by its own clock. */
const GRANT_HOLDS_MS = LEASE_TTL_MS - LEASE_RENEW_EVERY_MS
/** The answers of a write its authority counted as its holder's activity,
 *  under the holder's grant. */
const COUNTED_ANSWERS: ReadonlySet<unknown> = new Set<LeaseRegistered | LeaseRemoved>([
  'registered',
  'stale',
  'removed',
])

/** A grant asked for at a target: `pending` until the target answers, then `held`,
 *  or `failed` where the call failed. */
type Grant = { readonly granted: Promise<number>; state: 'pending' | 'held' | 'failed' }

/** A Durable Object's grants at the authorities it holds leases at, and
 *  the order of its writes there. */
class HolderGrants {
  private readonly grants = new Map<string, Grant>()
  /** By target: when the latest call the target counted as this DO's activity was sent. */
  private readonly countedAt = new Map<string, number>()
  private seq = 0
  private sweepAt = 0

  /** Sends `write` with this DO's next order at `target`, getting a grant from
   *  `grant` first where it has none, or where the target may have dropped it since,
   *  and again where the target answers that the grant is no longer this DO's, or
   *  where a grant another write asked for failed. `write` is called at once, with
   *  the order still to come, so it takes its place among this DO's calls to
   *  `target` before the grant is answered. */
  async send<T>(
    target: string,
    grant: () => Promise<number>,
    write: (order: Promise<LeaseOrder>) => Promise<T | 'regrant'>,
  ): Promise<T> {
    this.sweep(Date.now())
    for (let regrants = 0; ; regrants++) {
      const sentAt = Date.now()
      const known = this.grants.get(target)
      const shared = known !== undefined && (known.state === 'pending' || !this.mayBeDropped(target, sentAt))
      let current: Grant
      if (shared) current = known
      else current = this.ask(target, grant, sentAt)
      const seq = ++this.seq
      let answer: T | 'regrant'
      try {
        answer = await write(current.granted.then((grant) => ({ grant, seq })))
      } catch (error) {
        // The grant another write asked for, in that write's time and while it
        // wanted it, failed: this one asks again.
        if (!shared || current.state !== 'failed' || regrants === REGRANTS) throw error
        continue
      }
      if (answer !== 'regrant') {
        if (COUNTED_ANSWERS.has(answer)) this.counted(target, sentAt)
        return answer
      }
      if (this.grants.get(target) === current) this.grants.delete(target)
      if (regrants === REGRANTS) {
        throw new Error(`The Durable Object at '${target}' refused each grant it issued`)
      }
    }
  }

  /** `write` under `order`, once its grant is answered: the call made with it takes its
   *  place in the line at once. */
  async afterGrant<Authority, T>(
    order: Promise<LeaseOrder>,
    write: (authority: Authority, order: LeaseOrder) => Promise<T>,
  ): Promise<(authority: Authority) => Promise<T>> {
    const granted = await order
    return (authority) => write(authority, granted)
  }

  /** Waits for the first removal attempt. Retries transient failures until the lease expires. */
  removeUntilDone(send: (deadline: number) => Promise<unknown>, pausedFor: () => number): Promise<void> {
    const first = createDeferred()
    const expires = Date.now() + LEASE_TTL_MS + CLOUDFLARE_RETRY_WINDOW_MS
    void remove()
    return first.promise

    async function remove() {
      for (let wait = REMOVE_RETRY_MIN_MS; Date.now() < expires; wait = Math.min(wait * 2, REMOVE_RETRY_MAX_MS)) {
        try {
          await send(Math.min(Date.now() + LEASE_CALL_DEADLINE_MS, expires))
          break
        } catch (error) {
          if (wait === REMOVE_RETRY_MIN_MS) console.error(error)
          first.resolve()
          if (!retryRemoval(error)) break
          const delay = Math.max(wait, pausedFor())
          if (Date.now() + delay >= expires) break
          await new Promise((resolve) => setTimeout(resolve, delay))
        }
      }
      first.resolve()
    }
  }

  private sweep(now: number): void {
    if (now < this.sweepAt) return
    this.sweepAt = now + LEASE_TTL_MS
    for (const [target, grant] of this.grants) {
      if (grant.state !== 'pending' && this.expired(target, now)) this.grants.delete(target)
    }
    for (const target of this.countedAt.keys()) {
      if (this.expired(target, now)) this.countedAt.delete(target)
    }
  }

  private expired(target: string, now: number): boolean {
    return now - (this.countedAt.get(target) ?? -Infinity) >= LEASE_TTL_MS
  }

  /** A grant asked for now, which every write sent before it is answered waits for too. */
  private ask(target: string, grant: () => Promise<number>, sentAt: number): Grant {
    const asked: Grant = { granted: grant(), state: 'pending' }
    this.grants.set(target, asked)
    // A grant counts as activity where it is issued; one that failed is
    // asked for again by the next write.
    asked.granted.then(
      () => {
        asked.state = 'held'
        if (this.grants.get(target) === asked) this.counted(target, sentAt)
      },
      () => {
        asked.state = 'failed'
        if (this.grants.get(target) === asked) this.grants.delete(target)
      },
    )
    return asked
  }

  /** Whether `target` may have dropped this DO's grant by `sentAt`: it
   *  counted none of its calls for that long. */
  private mayBeDropped(target: string, sentAt: number): boolean {
    return sentAt - (this.countedAt.get(target) ?? -Infinity) >= GRANT_HOLDS_MS
  }

  /** `target` counted a call of this DO's that was sent at `sentAt`, as it
   *  does a renewal it answered renewed. */
  counted(target: string, sentAt: number): void {
    if (sentAt > (this.countedAt.get(target) ?? -Infinity)) this.countedAt.set(target, sentAt)
  }
}

function retryRemoval(error: unknown): boolean {
  if (isRetryable(error) || isOverloaded(error) || error instanceof CallTimedOut) return true
  if (error instanceof CallNotSent) return error.reason !== 'unwanted'
  return hasProp(error, 'code', 'string') && (error.code === 'ECONNRESET' || error.code === 'ETIMEDOUT')
}
