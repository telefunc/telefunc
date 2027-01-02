export { readCalls }
export type { Call }

import { SyntaxKind, type Node, type PropertyAccessExpression } from 'typescript/ast'
import { isAwaitExpression, isCallExpression, isOptionalChain, isPropertyAccessExpression } from 'typescript/ast/is'
import type { Type } from 'typescript/async'
import { getAt } from '../../../../../utils/getAt.js'
import type { Ref } from '../../../../server/shield/types/TypeTable.js'
import type { Program } from './Program.js'
import type { TypeReader } from './TypeReader.js'

type Call = { start: number; end: number; name: string; ref: Ref; continuation: string }

async function readCalls(file: string, code: string, program: Program, reader: TypeReader): Promise<Call[]> {
  const { checker, compiled } = program
  const module = await compiled.getSourceFile(file)
  let offset = 0
  if (code.startsWith('\uFEFF')) offset = 1
  // The file on disk may already have changed since the bundler read it.
  if (!module || module.text !== code.slice(offset)) return []
  const methods: PropertyAccessExpression[] = []
  function visit(node: Node): void {
    if (isCallExpression(node) && isPropertyAccessExpression(node.expression)) methods.push(node.expression)
    node.forEachChild(visit)
  }
  visit(module)
  if (methods.length === 0) return []
  const receivers = await checker.getTypeAtLocation(methods.map((method) => method.expression))
  const found = await Promise.all(receivers.map(readCall))
  return found.filter((call) => call !== undefined)

  async function readCall(receiver: Type, index: number) {
    if (!(await marked(receiver))) return
    const { parent: call, name } = getAt(methods, index)
    const result = await checker.getAwaitedType(await checker.getTypeAtLocation(call))
    if (!result) return
    const type = await marked(result)
    if (!type) return
    const ref = await reader.found.add(type, { position: 'returned', stopsBuild: false, path: [] })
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
    return { start: expression.getStart() + offset, end: end + offset, name: name.text, ref, continuation }
  }

  async function marked(type: Type) {
    const value = await checker.getNonNullableType(type)
    const properties = await checker.getPropertiesOfType(value)
    if (properties.some((property) => property.escapedName === program.namedTypes.markerName)) return value
  }
}
