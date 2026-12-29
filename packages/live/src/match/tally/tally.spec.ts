import assert from 'node:assert'
import { describe, expect, it } from 'vitest'
import type { Column } from '../../core/catalog.js'
import type { Alias } from '../readShape.js'
import type { RowChange } from './rows.js'
import type { GroupsShape, Measure } from './shape.js'
import { tallyOf } from './tally.js'

const userId: Column = {
  name: 'user_id',
  category: 'N',
  type: 'int4',
  sqlType: 'pg_catalog.int4',
  base: ['pg_catalog', 'int4'],
  collation: { source: 'default', orderable: false, deterministic: true },
  notNull: false,
  generated: false,
}
const priority: Column = { ...userId, name: 'priority' }
const todos = { name: 'todos' } as Alias

type Group = {
  /** User 1's todos: how many, by priority. */
  todos: [priority: number | null, count: number][]
  /** What the group is in the result with, after `user_id`; not in it without. */
  shown?: (number | null)[]
}

/** Tells whether a change may alter user 1's group of `SELECT user_id, … FROM todos GROUP BY user_id HAVING …`. */
function tallied(read: { measures?: Measure['kind'][]; having?: [operator: string, bound: number] }, group: Group) {
  const { measures = [], having } = read
  const compared = measures.at(-1)
  const shape: GroupsShape = {
    kind: 'groups',
    alias: todos,
    groupBy: [userId],
    countsRows: true,
    measures: measures.map((kind) => ({ kind, column: priority, operand: 0 }) as Measure),
    outputs: having ? [] : measures.map((_, measure) => ({ measure, hidden: measure + 1 })),
    otherAggregates: false,
    otherColumns: false,
    having: having ? [{ measure: compared ? measures.length - 1 : 'rows', operator: having[0], operand: 0 }] : [],
  }
  const text = (value: number | null) => (value === null ? null : String(value))
  const total = group.todos.reduce((sum, [, count]) => sum + count, 0)
  const counts = [
    [JSON.stringify(['0', '1']), String(total)],
    ...measures.flatMap((_, i) =>
      group.todos.map(([value, count]) => [JSON.stringify([String(i + 1), '1', text(value)]), String(count)]),
    ),
  ]
  const hiddenRows = group.shown ? [['1', ...group.shown.map(text)]] : []
  const tally = tallyOf(shape, [having ? String(having[1]) : null], hiddenRows, counts)
  assert(tally)
  return (change: Partial<RowChange>) => tally.changed(todos, { surely: true, several: false, ...change })
}

const todo = (value: number | null) => ({ user_id: '1', priority: value === null ? null : String(value) })

describe('a group kept by HAVING', () => {
  // The count may be 2 or 3 after an insert counted already or not: neither is more than 3.
  it("stays out of the result while its count can't cross the bound", () => {
    const changed = tallied({ having: ['>', 3] }, { todos: [[1, 2]] })
    expect(changed({ now: todo(1) })).toBe(false)
    expect(changed({ now: todo(1) })).toBe(true)
  })

  // Every todo of user 1 may be gone: the count is anywhere from 0 to 5, 3 among them.
  it('may enter it when its count may be an equal bound between its ends', () => {
    const changed = tallied({ having: ['=', 3] }, { todos: [[1, 5]] })
    expect(changed({ old: { user_id: '1' }, surely: false, several: true })).toBe(true)
  })

  // User 1 has 5 todos and is in the result of `count(*) > 1`. A todo is inserted after the read and before its counts
  // query, which counts it: 6. Its change arrives after them, and can't tell it was counted. Then 5 deletes leave one.
  it('may leave it after a change its counts held already', () => {
    const changed = tallied({ having: ['>', 1] }, { todos: [[1, 6]], shown: [] })
    const invalidated = [changed({ now: todo(1) })]
    for (let i = 0; i < 5; i++) invalidated.push(changed({ old: todo(1) }))
    expect(invalidated.some(Boolean)).toBe(true)
  })

  it('keeps its count when a row of it changes', () => {
    const changed = tallied({ having: ['>', 0] }, { todos: [[5, 1]], shown: [] })
    expect(changed({ old: todo(5), now: todo(6) })).toBe(false)
  })

  describe('by its sum()', () => {
    const above10 = { measures: ['sum'], having: ['>', 10] } satisfies Parameters<typeof tallied>[0]

    // 5 + 7 = 12: with a 3 counted or not, the sum is 12 or 15, more than 10 either way.
    it('stays in the result while an insert only raises it above the bound', () => {
      expect(
        tallied(above10, {
          todos: [
            [5, 1],
            [7, 1],
          ],
          shown: [],
        })({ now: todo(3) }),
      ).toBe(false)
    })
    // A -4 counted or not: 8 or 12, and 8 isn't more than 10.
    it('may leave it when a negative value may take it below the bound', () => {
      expect(
        tallied(above10, {
          todos: [
            [5, 1],
            [7, 1],
          ],
          shown: [],
        })({ now: todo(-4) }),
      ).toBe(true)
    })
    // 8: a -2 gives 6 or 8, a 5 gives 8 or 13.
    it('stays out of the result while it stays below the bound', () => {
      expect(tallied(above10, { todos: [[8, 1]] })({ now: todo(-2) })).toBe(false)
      expect(tallied(above10, { todos: [[8, 1]] })({ now: todo(5) })).toBe(true)
    })
    // `sum()` of no value but `NULL` is `NULL`, which no comparison keeps; a 0 counted makes it 0.
    it('stays out of the result without a value, until one comes', () => {
      const changed = tallied({ measures: ['sum'], having: ['=', 0] }, { todos: [[null, 1]] })
      expect(changed({ now: todo(null) })).toBe(false)
      expect(changed({ now: todo(0) })).toBe(true)
    })
    // -3 + -3 = -6: a -3 gone or not, -3 or -6, and -3 isn't less than -5.
    it('may leave it when a delete of a negative value may take it above the bound', () => {
      const changed = tallied({ measures: ['sum'], having: ['<', -5] }, { todos: [[-3, 2]], shown: [] })
      expect(changed({ old: todo(-3) })).toBe(true)
    })
    // The 3 inserted then deleted was never surely there: the sum stays 11 at least.
    it('keeps its least value through rows that come and go', () => {
      const changed = tallied(above10, { todos: [[11, 1]], shown: [] })
      for (let i = 0; i < 5; i++) {
        expect(changed({ now: todo(3) })).toBe(false)
        expect(changed({ old: todo(3) })).toBe(false)
      }
    })
  })

  describe('by its max()', () => {
    const above5 = { measures: ['comparedMax'], having: ['>', 5] } satisfies Parameters<typeof tallied>[0]

    it('stays in the result while a value is above the bound, whichever is the greatest', () => {
      const changed = tallied(above5, {
        todos: [
          [3, 4],
          [7, 1],
          [9, 1],
        ],
        shown: [],
      })
      expect(changed({ now: todo(20) })).toBe(false)
      expect(changed({ old: todo(9) })).toBe(false)
      expect(changed({ old: todo(7) })).toBe(true)
    })
    it('stays out of it while no value is above the bound', () => {
      const changed = tallied(above5, { todos: [[3, 1]] })
      expect(changed({ now: todo(5) })).toBe(false)
      expect(changed({ now: todo(6) })).toBe(true)
    })
    // Without a value, `max()` is `NULL`, which isn't less than 5.
    it('may leave it when its last value may be gone', () => {
      const changed = tallied(
        { measures: ['comparedMax'], having: ['<', 5] },
        {
          todos: [
            [null, 1],
            [3, 1],
          ],
          shown: [],
        },
      )
      expect(changed({ old: todo(3) })).toBe(true)
    })
  })
})

describe('a group shown with its max()', () => {
  const max = { measures: ['max'] } satisfies Parameters<typeof tallied>[0]

  it('may differ once a greater value comes, or the last row having it goes', () => {
    const changed = tallied(max, { todos: [[9, 2]], shown: [9] })
    expect(changed({ now: todo(4) })).toBe(false)
    expect(changed({ old: todo(4) })).toBe(false)
    expect(changed({ now: todo(9) })).toBe(false)
    expect(changed({ old: todo(9) })).toBe(false)
    expect(changed({ old: todo(9) })).toBe(true)
    expect(tallied(max, { todos: [[9, 2]], shown: [9] })({ now: todo(10) })).toBe(true)
  })
  it('may differ once a value comes to one without any', () => {
    const changed = tallied(max, { todos: [[null, 1]], shown: [null] })
    expect(changed({ now: todo(null) })).toBe(false)
    expect(changed({ now: todo(1) })).toBe(true)
  })
  it('may differ after a delete of several rows that may have it', () => {
    const several = { surely: false, several: true }
    const group: Group = { todos: [[9, 2]], shown: [9] }
    expect(tallied(max, group)({ old: { user_id: '2' }, ...several })).toBe(false)
    expect(tallied(max, group)({ old: { user_id: '1' }, ...several })).toBe(true)
  })
})

describe('a group shown with its count(DISTINCT)', () => {
  const distinct = { measures: ['distinct'] } satisfies Parameters<typeof tallied>[0]

  it('may differ once a new value comes, or the last row of one goes', () => {
    const changed = tallied(distinct, {
      todos: [
        [1, 2],
        [2, 1],
      ],
      shown: [2],
    })
    expect(changed({ now: todo(1) })).toBe(false)
    expect(changed({ now: todo(null) })).toBe(false)
    expect(changed({ old: todo(1) })).toBe(false)
    expect(changed({ old: todo(2) })).toBe(true)
    expect(tallied(distinct, { todos: [[1, 1]], shown: [1] })({ now: todo(2) })).toBe(true)
  })
  it('may differ when a row takes another value', () => {
    const changed = tallied(distinct, {
      todos: [
        [1, 2],
        [2, 2],
      ],
      shown: [2],
    })
    expect(changed({ old: todo(1), now: todo(2) })).toBe(false)
    expect(changed({ old: todo(1), now: todo(2) })).toBe(true)
  })
})
