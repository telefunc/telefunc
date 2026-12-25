import { describe, expect, it, vi } from 'vitest'
import { hasNodeSqlite, sqliteStorage } from '../../test/cloudflareSql.js'
import { HolderGrants, Leases } from './leases.js'
import type { SqlBinding } from './sqlStorage.js'

/** An authority's lease rows on the SQLite stand-in, and a holder `member` granted at time 0. */
function authority() {
  const { sql } = sqliteStorage()
  const leases = new Leases(sql, 0)
  const grant = leases.grant('member', 0)
  const lease = (id: string) => ({ scope: 'room:test', holder: 'member', lease: id, bucket: 'weur' })
  return {
    sql,
    leases,
    grant,
    register: (id: string, seq: number, now = 0, order = { grant, seq }) =>
      leases.register({ lease: lease(id), order, now }),
    remove: (id: string, seq: number, now = 0) => {
      const order = { grant, seq }
      return leases.remove({ lease: lease(id), order, now })
    },
    live: (now = 0) => leases.live(['room:test'], now),
  }
}

// Each write of a holder carries its grant and a sequence number in the order the holder sent them; the authority gets
// them in any order, and applies a write only if it is after the latest it applied.
describe.runIf(hasNodeSqlite)("an authority's leases", () => {
  it('refuse a register that arrives after the removal sent after it', () => {
    const { register, remove, live } = authority()
    expect(remove('l1', 2)).toBe('removed')
    expect(register('l1', 1)).toBe('stale')
    expect(live()).toEqual([])
  })

  it("keep a holder's newer lease when its older lease's register arrives after it", () => {
    const { sql, register } = authority()
    expect(register('l2', 2)).toBe('registered')
    expect(register('l1', 1)).toBe('stale')
    expect(sql.exec('SELECT lease FROM telefunc_lease').toArray()).toEqual([{ lease: 'l2' }])
  })

  it('refuse a write under a grant the authority dropped, once the holder held nothing for 90 s', () => {
    const { leases, grant, register, remove } = authority()
    expect(register('l1', 1)).toBe('registered')
    expect(remove('l1', 2, 1_000)).toBe('removed')
    leases.sweep(91_001)
    expect(register('l1', 3, 91_001, { grant, seq: 3 })).toBe('regrant')
  })

  it('answer a renewal of a lapsed lease lapsed, and keep it lapsed', () => {
    const { leases, register, live } = authority()
    expect(register('l1', 1)).toBe('registered')
    const held = { scope: 'room:test', holder: 'member', lease: 'l1' }
    expect(leases.renew({ lease: held, now: 90_001 })).toBe('lapsed')
    expect(live(90_001)).toEqual([])
  })

  it('keep a lapse it skipped a delivery for after the authority restarts', () => {
    const { sql, register, live } = authority()
    expect(register('l1', 1)).toBe('registered')
    expect(live(90_001)).toEqual([])
    const restarted = new Leases(sql, 100_000)
    expect(restarted.live(['room:test'], 100_000)).toEqual([])
    const held = { scope: 'room:test', holder: 'member', lease: 'l1' }
    expect(restarted.renew({ lease: held, now: 100_000 })).toBe('lapsed')
  })

  it('write nothing for a renewal that wakes the authority', () => {
    const { sql, register } = authority()
    expect(register('l1', 1)).toBe('registered')
    const held = { scope: 'room:test', holder: 'member', lease: 'l1' }
    const writes: string[] = []
    const counted = {
      exec: (query: string, ...bindings: SqlBinding[]) => {
        const cursor = sql.exec(query, ...bindings)
        if (cursor.rowsWritten > 0) writes.push(query)
        return cursor
      },
    }
    for (let now = 30_000; now <= 300_000; now += 30_000) {
      expect(new Leases(counted, now).renew({ lease: held, now })).toBe('renewed')
    }
    expect(writes).toEqual([])
  })

  it('lapse 90 s after the first delivery to a holder that is gone, however often the authority restarts', () => {
    const { sql, register } = authority()
    expect(register('l1', 1)).toBe('registered')
    const member = [{ member: 'member', bucket: 'weur' }]
    const deliverAfterRestart = (now: number) => new Leases(sql, now).live(['room:test'], now)
    expect(deliverAfterRestart(600_000)).toEqual(member)
    expect(deliverAfterRestart(660_000)).toEqual(member)
    expect(deliverAfterRestart(690_000)).toEqual([])
  })
})

it('retries only transient removals and stops when the last lease could have expired', async () => {
  vi.useFakeTimers()
  const logged = vi.spyOn(console, 'error').mockImplementation(() => {})
  try {
    const grants = new HolderGrants()
    const permanent = vi.fn(async () => {
      throw new Error('unknown method')
    })
    const transient = vi.fn(async (_deadline: number) => {
      throw Object.assign(new Error('connection reset'), { retryable: true })
    })
    const started = Date.now()
    await grants.removeUntilDone(permanent, () => 0)
    await grants.removeUntilDone(transient, () => 0)
    await vi.advanceTimersByTimeAsync(100_000)
    expect(permanent).toHaveBeenCalledTimes(1)
    expect(transient.mock.calls.length).toBeGreaterThan(1)
    expect(transient.mock.calls.at(-1)?.[0]).toBe(started + 100_000)
    expect(vi.getTimerCount()).toBe(0)
  } finally {
    logged.mockRestore()
    vi.useRealTimers()
  }
})
