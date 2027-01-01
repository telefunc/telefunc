export { SetTally }

import { getOrCreate } from 'telefunc/__internal'
import { tupleKey, type HiddenValue } from '../../core/types.js'
import type { Column } from '../../core/catalog.js'
import { assert } from '../../util/assert.js'
import type { Alias } from '../readShape.js'
import { and, isTrue, mayBeTrue, not, or, type Truth } from '../truth.js'
import { Growth } from './growth.js'
import { presenceOf, type Range } from './range.js'
import { mayHave, type CountedRows, type RowChange } from './rows.js'
import type { SetShape, SetTree } from './shape.js'
import type { Tally } from './tally.js'

/** An output row of a set operation: how many rows of each source have it, and whether the read returned it. */
type Output = { texts: HiddenValue[]; sources: Range[]; isShown: boolean }

/** The tally of a set operation. */
class SetTally implements Tally {
  private readonly shape: SetShape
  private readonly outputs = new Map<string, Output>()
  private readonly growth = new Growth()

  static of(shape: SetShape, hiddenRows: HiddenValue[][], counts: CountedRows[]): SetTally | undefined {
    const tally = new SetTally(shape)
    for (const { part, texts, rows } of counts) {
      const output = tally.outputOf(texts)
      if (!output) return undefined
      const range = rangeOf(output.sources, part)
      range.lo += rows
      range.hi += rows
    }
    tally.growth.start()
    for (const row of hiddenRows) {
      const output = tally.outputOf(row)
      if (!output) return undefined
      output.isShown = true
    }
    return tally
  }

  private constructor(shape: SetShape) {
    this.shape = shape
  }

  changed(alias: Alias, change: RowChange): boolean {
    const touched: Output[] = []
    for (const [source, { alias: sourceAlias, columns }] of this.shape.sources.entries()) {
      if (sourceAlias !== alias) continue
      const outputs = this.touchedBy(change, source, columns)
      if (!outputs) return true
      touched.push(...outputs)
    }
    return this.growth.isOver || touched.some((output) => this.mayDiffer(output))
  }

  /** The outputs of `source` that `change` may alter; `undefined` when one can't be told. */
  private touchedBy(change: RowChange, source: number, columns: Column[]): Output[] | undefined {
    if (change.several) return this.mayLeave(source, columns, change)
    return this.moved(source, columns, change)
  }

  /** The outputs a row leaves and enters; `undefined` when one can't be told. */
  private moved(source: number, columns: Column[], { old, now, surely }: RowChange): Output[] | undefined {
    const outputs: Output[] = []
    const [before, after] = [old, now].map((row) => row && this.outputOf(columns.map((c) => row[c.name])))
    if ((old && !before) || (now && !after)) return undefined
    // Counted where it was.
    if (surely && before === after) return outputs
    if (before) {
      const range = rangeOf(before.sources, source)
      range.lo = Math.max(0, range.lo - 1)
      outputs.push(before)
    }
    if (after) {
      rangeOf(after.sources, source).hi++
      outputs.push(after)
    }
    return outputs
  }

  /** The outputs of every row having what `old` tells, any number of which may be gone. */
  private mayLeave(source: number, columns: Column[], { old }: RowChange): Output[] {
    assert(old)
    const outputs = [...this.outputs.values()].filter(({ texts }) => mayHave(old, columns, texts))
    for (const output of outputs) rangeOf(output.sources, source).lo = 0
    return outputs
  }

  private mayDiffer({ sources, isShown }: Output): boolean {
    const present = member(this.shape.tree, sources)
    if (isShown) return !isTrue(present)
    return mayBeTrue(present)
  }

  private outputOf(texts: HiddenValue[]): Output | undefined {
    const { sources } = this.shape
    const [first] = sources
    assert(first)
    const key = tupleKey(first.columns, texts)
    if (key === undefined) return undefined
    return getOrCreate(this.outputs, key, () => {
      this.growth.add()
      return { texts, sources: sources.map(() => ({ lo: 0, hi: 0 })), isShown: false }
    })
  }
}

/** Whether an output row is in the set operation's result. */
function member(tree: SetTree, sources: Range[]): Truth {
  if (typeof tree === 'number') return presenceOf(rangeOf(sources, tree))
  const [left, right] = [member(tree.left, sources), member(tree.right, sources)]
  if (tree.op === 'union') return or(left, right)
  if (tree.op === 'intersect') return and(left, right)
  return and(left, not(right))
}

function rangeOf(sources: Range[], source: number): Range {
  const range = sources[source]
  assert(range)
  return range
}
