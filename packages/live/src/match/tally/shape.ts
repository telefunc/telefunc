export type { TallyShape, GroupsShape, SetShape, SetTree, SetSource, Measure, Test }

import type { Column } from '../../core/catalog.js'
import type { Alias } from '../readShape.js'

/** A read decided by how many matching rows have which values, which `countsQuery()` counts right after it. */
type TallyShape = GroupsShape | SetShape

type GroupsShape = {
  kind: 'groups'
  /** The one table it reads. */
  alias: Alias
  /** The `GROUP BY` columns, a result row's first hidden ones; without any, one group is there even without rows. */
  groupBy: Column[]
  /** Each group's rows are counted: they decide whether it's in the result, or `HAVING` compares them. */
  countsRows: boolean
  /** What is kept of each group's rows, besides how many there are. */
  measures: Measure[]
  /** The `min`, `max` and `count(DISTINCT)` it returns or sorts by, and the hidden column holding each. */
  outputs: { measure: number; hidden: number }[]
  /** It returns or sorts by another aggregate, which a row entering or leaving its group can change. */
  otherAggregates: boolean
  /** It returns or sorts by a column neither `groupBy` nor `outputs` holds, which any change to a row can change. */
  otherColumns: boolean
  /** `HAVING`, as comparisons that all hold. */
  having: Test[]
}

/** What is kept of a group's values of `column`; `compared…`: only how each compares with an operand of the read. */
type Measure =
  | { kind: 'min' | 'max' | 'distinct' | 'sum'; column: Column }
  | { kind: 'comparedMin' | 'comparedMax'; column: Column; operand: number }

/** `measures[measure] operator operand`, or the number of rows (`'rows'`), `operand` one of the read's. */
type Test = { measure: number | 'rows'; operator: string; operand: number }

/** The result's rows are the hidden columns: a set operation's output. */
type SetShape = { kind: 'set'; sources: SetSource[]; tree: SetTree }

/** A branch of a set operation, and its output. */
type SetSource = { alias: Alias; columns: Column[] }

/** A branch, by its source's index, or a set operation of two. */
type SetTree = number | { op: 'union' | 'intersect' | 'except'; left: SetTree; right: SetTree }
