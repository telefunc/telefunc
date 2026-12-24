import assert from 'node:assert'
import { describe, expect, it } from 'vitest'
import type { Column } from '../core/catalog.js'
import type { Alias } from './readShape.js'
import { Tally } from './tally.js'
import type { TallyShape } from './tallyShape.js'

const userId: Column = {
  name: 'user_id',
  category: 'N',
  type: 'int4',
  sqlType: 'pg_catalog.int4',
  base: ['pg_catalog', 'int4'],
  orderableText: true,
  deterministic: true,
}
const priority: Column = { ...userId, name: 'priority' }
const todos = { name: 'todos' } as Alias

/** A tally of `SELECT user_id FROM todos GROUP BY user_id HAVING count(*) <operator> 3`, user 1 counted `count` todos,
 *  so not in the result. */
function tallyOf(count: number, operator: string): Tally {
  const shape: TallyShape = {
    sources: [{ alias: todos, columns: [userId], groupColumns: 1 }],
    rule: {
      kind: 'groups',
      grouped: true,
      groupHidden: [0],
      outputs: [],
      otherAggregates: false,
      otherColumns: false,
      having: [{ aggregate: { kind: 'count' }, operator, operand: 0 }],
    },
  }
  const tally = Tally.of(shape, ['3'], [], [[JSON.stringify(['0', '1']), String(count)]])
  assert(tally)
  return tally
}

/** A tally of `SELECT user_id FROM todos GROUP BY user_id HAVING sum(priority) <operator> <bound>`, user 1's todos
 *  of the priorities `values`, in the result when `shown`. */
function sumTallyOf(values: (number | null)[], operator: string, bound: number, shown: boolean): Tally {
  const shape: TallyShape = {
    sources: [{ alias: todos, columns: [userId, priority], groupColumns: 1 }],
    rule: {
      kind: 'groups',
      grouped: true,
      groupHidden: [0],
      outputs: [],
      otherAggregates: false,
      otherColumns: false,
      having: [{ aggregate: { kind: 'sum', column: 1 }, operator, operand: 0 }],
    },
  }
  const counts = Map.groupBy(values, String)
  const state = [...counts].map(([, same]) => [
    JSON.stringify(['0', '1', same[0] === null ? null : String(same[0])]),
    String(same.length),
  ])
  const tally = Tally.of(shape, [String(bound)], shown ? [['1']] : [], state)
  assert(tally)
  return tally
}

const todo = (priority: number | null) => ({ user_id: '1', priority: priority === null ? null : String(priority) })

describe('Tally', () => {
  // The count may be 2 or 3 after an insert counted already or not: neither is more than 3.
  it("keeps a group out of the result while its counts can't cross the bound", () => {
    const tally = tallyOf(2, '>')
    const row = { user_id: '1' }
    expect(tally.changed(todos, { now: row, surely: true, several: false })).toBe(false)
    expect(tally.changed(todos, { now: row, surely: true, several: false })).toBe(true)
  })

  // Every todo of user 1 may be gone: the count is anywhere from 0 to 5, 3 among them.
  it('counts a group whose count may reach an equal bound between its ends', () => {
    const tally = tallyOf(5, '=')
    expect(tally.changed(todos, { old: { user_id: '1' }, surely: false, several: true })).toBe(true)
  })

  // `SELECT user_id FROM todos GROUP BY user_id HAVING count(*) > 1`: user 1 has 5 todos and is in the result. A
  // todo of user 1 is inserted after the read and before its counts query, which counts it: 6. Its change arrives
  // after them (from another server, or late), and can't tell it was counted. Then 5 deletes leave user 1 one todo.
  it('invalidates a group that a change counted already can no longer keep in the result', () => {
    const shape: TallyShape = {
      sources: [{ alias: todos, columns: [userId], groupColumns: 1 }],
      rule: {
        kind: 'groups',
        grouped: true,
        groupHidden: [0],
        outputs: [],
        otherAggregates: false,
        otherColumns: false,
        having: [{ aggregate: { kind: 'count' }, operator: '>', operand: 0 }],
      },
    }
    const tally = Tally.of(shape, ['1'], [['1']], [[JSON.stringify(['0', '1']), '6']])
    assert(tally)
    const row = { user_id: '1' }
    const invalidated = [tally.changed(todos, { now: row, surely: true, several: false })]
    for (let i = 0; i < 5; i++) invalidated.push(tally.changed(todos, { old: row, surely: true, several: false }))
    expect(invalidated.some(Boolean)).toBe(true)
  })

  describe('sum()', () => {
    // 5 + 7 = 12, in the result: with a 3 counted or not, the sum is 12 or 15, more than 10 either way.
    it('keeps a group in the result while an insert only raises its sum above the bound', () => {
      expect(sumTallyOf([5, 7], '>', 10, true).changed(todos, { now: todo(3), surely: true, several: false })).toBe(
        false,
      )
    })

    // A -4 counted or not: 8 or 12, and 8 isn't more than 10.
    it('invalidates a group in the result that a negative value may take below the bound', () => {
      expect(sumTallyOf([5, 7], '>', 10, true).changed(todos, { now: todo(-4), surely: true, several: false })).toBe(
        true,
      )
    })

    // 8, not in the result: a -2 gives 6 or 8, a 5 gives 8 or 13.
    it('keeps a group out of the result while its sum stays below the bound', () => {
      expect(sumTallyOf([8], '>', 10, false).changed(todos, { now: todo(-2), surely: true, several: false })).toBe(
        false,
      )
      expect(sumTallyOf([8], '>', 10, false).changed(todos, { now: todo(5), surely: true, several: false })).toBe(true)
    })

    // `sum()` of no value but `NULL` is `NULL`, which no comparison keeps; a 0 counted makes it 0.
    it('keeps a group summing no value out of the result until a value comes', () => {
      expect(sumTallyOf([null], '=', 0, false).changed(todos, { now: todo(null), surely: true, several: false })).toBe(
        false,
      )
      expect(sumTallyOf([null], '=', 0, false).changed(todos, { now: todo(0), surely: true, several: false })).toBe(
        true,
      )
    })

    // -3 + -3 = -6, in the result: a -3 gone or not, -3 or -6, and -3 isn't less than -5.
    it('invalidates a group whose negative values a delete may take above the bound', () => {
      expect(sumTallyOf([-3, -3], '<', -5, true).changed(todos, { old: todo(-3), surely: true, several: false })).toBe(
        true,
      )
    })
  })
})
