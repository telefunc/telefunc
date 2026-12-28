export { writeReturnShields, writeArgumentShields }

import { ts } from 'ts-morph'
import { toPathKey } from '../../../../utils/pathKey.js'
import { getMember } from './getMember.js'
import { isTuple, js, separate, type Code, type ShieldWriter } from './ShieldWriter.js'

/** A generic type can contain larger and larger instances of itself: at most this many are searched inside each other. */
const MAX_INSTANCES = 16

/** A value that passes data later on: a function, or an object whose type has a `[TELEFUNC_SHIELDS]` property.
 *  `callable` is the `__telefunc_Type` of the function. */
type Site = { path: string; callable?: ts.Type; shields: ts.Symbol[] }

/** The shields of what a telefunction returns: they check the arguments that the client passes to a returned function. */
function writeReturnShields(telefunction: ts.Type, writer: ShieldWriter): Code {
  const sites = findSites(getMember(telefunction, 'result', writer.checker), [], writer)
  return writeSites(sites, writer, (callable) => js`args: ${writer.writeParameters(callable)}`)
}

/** The shields of a telefunction's arguments: they check what a function passed by the client returns. */
function writeArgumentShields(telefunction: ts.Type, writer: ShieldWriter): Code {
  const { checker } = writer
  const sites = findSites(getMember(telefunction, 'parameters', checker), [], writer)
  return writeSites(sites, writer, (callable) => {
    const result = getMember(callable, 'result', checker)
    return js`return: [${writer.write(getMember(result, 'type', checker))}]`
  })
}

/** Descends into tuples, mapped types and anonymous objects only: named types and arrays have no nested shields.
 *  `value` is a `__telefunc_Type`. */
function findSites(value: ts.Type, segments: string[], writer: ShieldWriter, parents: ts.Type[] = []): Site[] {
  const { checker, shieldTypes } = writer
  const path = toPathKey(segments)
  // `onProgress?: () => void` is `undefined` or a function
  const type = checker.getNonNullableType(getMember(value, 'type', checker))
  const isCallable = checker.getSignaturesOfType(type, ts.SignatureKind.Call).length > 0
  if (isCallable) return [{ path, callable: value, shields: [] }]
  const marker = checker.getPropertiesOfType(type).find((property) => property.escapedName === shieldTypes.markerName)
  if (marker) return [{ path, shields: checker.getPropertiesOfType(checker.getTypeOfSymbol(marker)) }]
  // The type contains itself
  if (parents.includes(type)) return []
  // The instances of a generic type share its symbol
  if (parents.filter((parent) => parent.symbol === type.symbol).length === MAX_INSTANCES) {
    writer.isIncomplete = true
    return []
  }
  const findInside = (child: ts.Type, segment: string) =>
    findSites(child, [...segments, segment], writer, [...parents, type])
  const inside = checker.getNonNullableType(getMember(value, 'inside', checker))
  if (isTuple(inside, checker)) {
    return checker.getTypeArguments(inside).flatMap((element, i) => findInside(element, String(i)))
  }
  if (!isAnonymousOrMapped(type)) return []
  const properties = checker.getPropertiesOfType(inside)
  return properties.flatMap((property) => findInside(checker.getTypeOfSymbol(property), property.name))
}

function isAnonymousOrMapped(type: ts.Type): boolean {
  if (!isObjectType(type)) return false
  return (type.objectFlags & (ts.ObjectFlags.Anonymous | ts.ObjectFlags.Mapped)) !== 0
}

function isObjectType(type: ts.Type): type is ts.ObjectType {
  return (type.flags & ts.TypeFlags.Object) !== 0
}

function writeSites(sites: Site[], writer: ShieldWriter, writeCallable: (callable: ts.Type) => Code): Code {
  const entries = sites.map(({ path, callable, shields }) => {
    const validators = shields.map(
      (shield) => js`${shield.name}: [${writer.write(writer.checker.getTypeOfSymbol(shield))}]`,
    )
    if (callable) validators.push(writeCallable(callable))
    return js`${JSON.stringify(path)}: { ${separate(validators)} }`
  })
  return separate(entries)
}
