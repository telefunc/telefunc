export { readCalls }
export type { Call }

import { SyntaxKind, type CallExpression, type Node } from 'typescript/ast'
import { isAwaitExpression, isCallExpression, isOptionalChain, isPropertyAccessExpression } from 'typescript/ast/is'
import type { Type } from 'typescript/async'
import { getAt } from '../../../../../utils/getAt.js'
import type { Ref } from '../../../../server/shield/types/TypeTable.js'
import type { Program } from './Program.js'
import type { TypeReader } from './TypeReader.js'

type Call = { start: number; end: number; name: string; ref: Ref; continuation: string }

async function readCalls(file: string, source: string, program: Program, reader: TypeReader): Promise<Call[]> {
  const { checker, compiled } = program
  const module = await compiled.getSourceFile(file)
  let offset = 0
  if (source.startsWith('\uFEFF')) offset = 1
  // The file on disk may already have changed since the bundler read it.
  if (!module || module.text !== source.slice(offset)) return []
  const calls: CallExpression[] = []
  function visit(node: Node): void {
    if (isCallExpression(node)) calls.push(node)
    node.forEachChild(visit)
  }
  visit(module)
  if (calls.length === 0) return []
  const types = await checker.getTypeAtLocation(calls)
  const refs = await Promise.all(types.map(readResult))
  const found: Call[] = []
  for (const [i, ref] of refs.entries()) {
    if (ref === undefined) continue
    const call = getAt(calls, i)
    let expression: Node = call
    if (isAwaitExpression(call.parent)) expression = call.parent
    // Wrapping obj?.open() would end the chain before .join().
    let { end } = expression
    let continuation = ''
    if (isOptionalChain(call) && isOptionalChain(call.parent)) {
      const next = getAt(call.parent.getChildren(), 1)
      end = next.getStart()
      if (next.kind === SyntaxKind.DotToken) continuation = '?'
      if (next.kind === SyntaxKind.OpenBracketToken) continuation = '?.'
    }
    let name = call.expression.getText()
    if (isPropertyAccessExpression(call.expression)) name = call.expression.name.text
    const start = expression.getStart() + offset
    found.push({ start, end: end + offset, name, ref, continuation })
  }
  return found

  async function readResult(type: Type) {
    const awaited = await checker.getAwaitedType(type)
    if (!awaited) return
    const result = await checker.getNonNullableType(awaited)
    const properties = await checker.getPropertiesOfType(result)
    if (!properties.some((property) => property.escapedName === program.namedTypes.markerName)) return
    return reader.found.add(result, { position: 'returned', stopsBuild: false, path: [] })
  }
}
