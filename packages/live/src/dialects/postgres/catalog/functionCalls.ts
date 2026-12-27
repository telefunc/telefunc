export { overloadsOf, callsIn }
export type { Overload }

import { getOrCreate } from 'telefunc/__internal'
import { assert } from '../../../util/assert.js'
import { namesOf, walk, type Node } from '../../../core/tree.js'
import { parseStatements } from '../sql.js'
import type { FunctionRow } from './query.js'

/** A function of the app's, among those of its name a call may mean: its input arguments' names (`''` for one without),
 *  and the expressions of its defaults, those of its last arguments. */
type Overload = { inputs: string[]; defaults: Node[]; variadic: boolean }

/** The argument modes (`pg_proc.proargmodes`) of input arguments: `IN`, `INOUT`, `VARIADIC`. */
const INPUT_MODES = new Set(['i', 'b', 'v'])

/** The mode of argument `i`: `proargmodes` has one for each name. */
function modeAt(modes: string[], i: number): string {
  const mode = modes[i]
  assert(mode !== undefined)
  return mode
}

/** Each function's overloads, by name, and the functions whose defaults don't parse: a call of one may run
 *  anything. */
function overloadsOf(functions: FunctionRow[]): {
  overloads: Map<string, Overload[]>
  unreadDefaults: Set<string>
} {
  const unreadDefaults = new Set<string>()
  const overloads = new Map<string, Overload[]>()
  for (const row of functions) {
    const { name, variadic } = row
    const defaults = defaultsOf(row)
    if (!defaults) unreadDefaults.add(name)
    getOrCreate(overloads, name, () => []).push({ inputs: inputsOf(row), defaults: defaults ?? [], variadic })
  }
  return { overloads, unreadDefaults }
}

/** The expressions of a function's defaults; `null` when they don't parse. */
function defaultsOf({ defaults }: FunctionRow): Node[] | null {
  if (defaults === null) return []
  const parsed = parseStatements(`SELECT ${defaults}`)
  if (!parsed) return null
  return ((parsed[0]?.SelectStmt.targetList ?? []) as Node[]).map((target) => target.ResTarget.val)
}

/** The names of a function's input arguments. */
function inputsOf({ argumentNames, argumentModes, inputCount }: FunctionRow): string[] {
  if (!argumentNames) return Array<string>(inputCount).fill('')
  if (!argumentModes) return argumentNames
  return argumentNames.filter((_, i) => INPUT_MODES.has(modeAt(argumentModes, i)))
}

/** The functions called below `node`, with those the defaults of the arguments they leave out call, theirs too. */
function callsIn(node: unknown, overloads: Map<string, Overload[]>, walked = new Set<Node>()): string[] {
  const called: string[] = []
  walk(node, (key, call) => {
    // A `CALL`'s has a key of its own.
    if (key !== 'FuncCall' && key !== 'funccall') return
    const name = namesOf(call.funcname).at(-1)
    assert(name !== undefined)
    called.push(name)
    for (const fallback of defaultsEvaluated(call, overloads.get(name) ?? [])) {
      if (walked.has(fallback)) continue
      walked.add(fallback)
      called.push(...callsIn(fallback, overloads, walked))
    }
  })
  return called
}

/** The defaults `call` evaluates: those of the arguments it leaves out, when one overload of its name takes its
 *  arguments and none is variadic; otherwise those of every overload, as the one it calls isn't known. */
function defaultsEvaluated(call: Node, overloads: Overload[]): Node[] {
  const args = (call.args ?? []) as Node[]
  const named = args.filter((arg) => arg.NamedArgExpr).map((arg) => arg.NamedArgExpr.name as string)
  const positional = args.length - named.length
  const taking = overloads.filter((overload) => takes(overload, positional, named))
  if (call.func_variadic || overloads.some((overload) => overload.variadic) || taking.length !== 1)
    return overloads.flatMap((overload) => overload.defaults)
  const [overload] = taking
  assert(overload)
  const { inputs, defaults } = overload
  const firstDefault = inputs.length - defaults.length
  return defaults.filter((_, i) => {
    const input = inputs[firstDefault + i]
    assert(input !== undefined)
    return firstDefault + i >= positional && !named.includes(input)
  })
}

/** Whether `overload` takes `positional` arguments followed by `named` ones: each named one is an argument after the
 *  positional ones, and every argument without a default is given. */
function takes({ inputs, defaults }: Overload, positional: number, named: string[]): boolean {
  if (positional > inputs.length || named.some((name) => inputs.indexOf(name) < positional)) return false
  return inputs.every((name, i) => i < positional || i >= inputs.length - defaults.length || named.includes(name))
}
