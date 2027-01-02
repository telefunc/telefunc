export { readCalls }
export type { Call }

import { SyntaxKind, type NewExpression, type Node, type PropertyAccessExpression } from 'typescript/ast'
import { isCallExpression, isNewExpression, isOptionalChain, isPropertyAccessExpression } from 'typescript/ast/is'
import type { Type } from 'typescript/async'
import { getAt } from '../../../../../utils/getAt.js'
import type { Ref } from '../../../../server/shield/types/TypeTable.js'
import type { Program } from './Program.js'
import type { TypeReader } from './TypeReader.js'

type Call = { method: 'typed' | 'created'; start: number; end: number; name: string; ref: Ref; optionalDot?: number }

async function readCalls(file: string, code: string, program: Program, reader: TypeReader): Promise<Call[]> {
  const { checker, compiled } = program
  const module = await compiled.getSourceFile(file)
  let offset = 0
  if (code.startsWith('\uFEFF')) offset = 1
  // The file on disk may already have changed since the bundler read it.
  if (!module || module.text !== code.slice(offset)) return []
  const calls: (NewExpression | PropertyAccessExpression)[] = []
  function visit(node: Node): void {
    if (isNewExpression(node)) calls.push(node)
    if (program.hasAddons && isCallExpression(node) && isPropertyAccessExpression(node.expression)) {
      calls.push(node.expression)
    }
    node.forEachChild(visit)
  }
  visit(module)
  if (calls.length === 0) return []
  const targets = calls.map((node) => {
    if (isNewExpression(node)) return node
    return node.expression
  })
  const types = await checker.getTypeAtLocation(targets)
  const found = await Promise.all(types.map(readCall))
  return found.filter((call) => call !== undefined)

  async function readCall(receiver: Type, index: number): Promise<Call | undefined> {
    const markedType = await marked(receiver)
    if (!markedType) return
    const method = getAt(calls, index)
    if (isNewExpression(method)) {
      const ref = await reader.found.add(markedType, { position: 'returned', stopsBuild: false, path: [] })
      const start = method.getStart() + offset
      return { method: 'created', start, end: method.end + offset, name: method.expression.getText(), ref }
    }
    const { parent: call, expression, name } = method
    if (expression.kind === SyntaxKind.SuperKeyword) return
    const result = await checker.getAwaitedType(await checker.getTypeAtLocation(call))
    if (!result) return
    const type = await marked(result)
    if (!type) return
    const ref = await reader.found.add(type, { position: 'returned', stopsBuild: false, path: [] })
    // In box?.room.join(), wrapping box?.room would end the chain before .join().
    let optionalDot
    if (isOptionalChain(expression) && !method.questionDotToken) {
      optionalDot = getAt(method.getChildren(), 1).getStart() + offset
    }
    return {
      method: 'typed',
      start: expression.getStart() + offset,
      end: expression.end + offset,
      name: name.text,
      ref,
      optionalDot,
    }
  }

  async function marked(type: Type) {
    const value = await checker.getNonNullableType(type)
    const properties = await checker.getPropertiesOfType(value)
    if (properties.some((property) => property.escapedName === program.namedTypes.markerName)) return value
  }
}
