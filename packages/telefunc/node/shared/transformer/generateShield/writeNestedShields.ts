export { writeReturnShields, writeArgumentShields }

import { ts } from 'ts-morph'
import { toPathKey } from '../../../../utils/pathKey.js'
import { getAwaitedReturnType, getConstraint, isRestParameter, isTuple, type ShieldWriter } from './ShieldWriter.js'

/** A value that passes data later on: a function, or an object whose type has a `[TELEFUNC_SHIELDS]` property. */
type Site = { path: string; signature?: ts.Signature; shields: ts.Symbol[] }

/** The shields of what a telefunction returns: they check the arguments that the client passes to a returned function. */
function writeReturnShields(telefunction: ts.Signature, writer: ShieldWriter): string {
  const sites = findSites(getAwaitedReturnType(telefunction, writer.checker), [], writer)
  return writeSites(sites, writer, (signature) => `args: ${writer.writeParameters(signature)}`)
}

/** The shields of a telefunction's arguments: they check what a function passed by the client returns. */
function writeArgumentShields(telefunction: ts.Signature, writer: ShieldWriter): string {
  const sites = getArgumentTypes(telefunction, writer.checker).flatMap((type, i) =>
    findSites(type, [String(i)], writer),
  )
  return writeSites(sites, writer, (signature) => {
    const returnType = getAwaitedReturnType(signature, writer.checker)
    return `return: [${writer.write(returnType)}]`
  })
}

/** The element types of a `...args: [string, number]` parameter are arguments of their own. */
function getArgumentTypes(signature: ts.Signature, checker: ts.TypeChecker): readonly ts.Type[] {
  return signature.getParameters().flatMap((parameter) => {
    const type = checker.getTypeOfSymbol(parameter)
    if (!isRestParameter(parameter)) return type
    const list = getConstraint(type, checker)
    if (isTuple(list, checker)) return checker.getTypeArguments(list)
    return type
  })
}

/** Descends into tuples, mapped types and anonymous objects only: named types and arrays have no nested shields. */
function findSites(type: ts.Type, segments: string[], writer: ShieldWriter, parents: ts.Type[] = []): Site[] {
  const { checker, shieldTypes } = writer
  const path = toPathKey(segments)
  const signature = checker.getSignaturesOfType(type, ts.SignatureKind.Call).at(-1)
  if (signature) return [{ path, signature, shields: [] }]
  const properties = checker.getPropertiesOfType(type)
  const marker = properties.find((property) => property.escapedName === shieldTypes.markerName)
  if (marker) return [{ path, shields: checker.getPropertiesOfType(checker.getTypeOfSymbol(marker)) }]
  // The type contains itself
  if (parents.includes(type)) return []
  const findInside = (child: ts.Type, segment: string) =>
    findSites(child, [...segments, segment], writer, [...parents, type])
  if (isTuple(type, checker)) {
    return checker.getTypeArguments(type).flatMap((element, i) => findInside(element, String(i)))
  }
  if (!isAnonymousOrMapped(type)) return []
  return properties.flatMap((property) => findInside(checker.getTypeOfSymbol(property), property.name))
}

function isAnonymousOrMapped(type: ts.Type): boolean {
  if (!isObjectType(type)) return false
  return (type.objectFlags & (ts.ObjectFlags.Anonymous | ts.ObjectFlags.Mapped)) !== 0
}

function isObjectType(type: ts.Type): type is ts.ObjectType {
  return (type.flags & ts.TypeFlags.Object) !== 0
}

function writeSites(sites: Site[], writer: ShieldWriter, writeFunction: (signature: ts.Signature) => string): string {
  const entries = sites.map(({ path, signature, shields }) => {
    const validators = shields.map(
      (shield) => `${shield.name}: [${writer.write(writer.checker.getTypeOfSymbol(shield))}]`,
    )
    if (signature) validators.push(writeFunction(signature))
    return `${JSON.stringify(path)}: { ${validators.join(', ')} }`
  })
  return entries.join(', ')
}
