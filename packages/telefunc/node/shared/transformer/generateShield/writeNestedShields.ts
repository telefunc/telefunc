export { writeReturnShields, writeArgumentShields }

import { ts } from 'ts-morph'
import { toPathKey } from '../../../../utils/pathKey.js'
import { getMember } from './getMember.js'
import { isObjectType } from './isObjectType.js'
import { isTooLarge } from './isTooLarge.js'
import { isTuple, type ShieldWriter } from './ShieldWriter.js'

/** A generic type can contain larger and larger instances of itself: at most this many are searched inside each other. */
const MAX_INSTANCES = 16

/** A value that passes data later on: a function, or an object whose type has a `[TELEFUNC_SHIELDS]` property.
 *  `callable` is the `__telefunc_Type` of the function. */
type Site = { path: string; callable?: ts.Type; shields: ts.Symbol[] }

/** The shields of what a telefunction returns: they check the arguments that the client passes to a returned function. */
function writeReturnShields(telefunction: ts.Type, writer: ShieldWriter): string {
  const sites = findSites(getMember(telefunction, 'result', writer.checker), [], writer)
  return writeSites(sites, writer, (callable) => `args: ${writer.writeParameters(callable)}`)
}

/** The shields of a telefunction's arguments: they check what a function passed by the client returns. */
function writeArgumentShields(telefunction: ts.Type, writer: ShieldWriter): string {
  const { checker } = writer
  const sites = findSites(getMember(telefunction, 'parameters', checker), [], writer)
  return writeSites(sites, writer, (callable) => {
    const result = getMember(callable, 'result', checker)
    return `return: [${writer.write(getMember(result, 'type', checker))}]`
  })
}

/** `value` is a `__telefunc_Type`. */
function findSites(value: ts.Type, segments: string[], writer: ShieldWriter, parents: ts.Type[] = []): Site[] {
  const { checker } = writer
  const site = readSite(value, writer)
  if (site) return [{ path: toPathKey(segments), ...site }]
  const type = readType(value, checker)
  // The type contains itself
  if (parents.includes(type)) return []
  // The instances of a generic type share its symbol
  if (parents.filter((parent) => parent.symbol === type.symbol).length === MAX_INSTANCES) {
    writer.isIncomplete = true
    return []
  }
  if (!searchSite(value, writer)) return []
  return readInside(value, checker).flatMap(({ segment, inside }) =>
    findSites(inside, [...segments, segment], writer, [...parents, type]),
  )
}

/** Whether there is a site inside: this reads each type once, while there can be countless paths to a type. */
function searchSite(value: ts.Type, writer: ShieldWriter): boolean {
  const { checker } = writer
  const values = new Map([[readType(value, checker), value]])
  // This loop also goes over the values that it adds
  for (const [type, found] of values) {
    if (readSite(found, writer)) return true
    if (isTooLarge(type, values.size, checker)) {
      writer.isIncomplete = true
      continue
    }
    for (const { inside } of readInside(found, checker)) values.set(readType(inside, checker), inside)
  }
  return false
}

function readSite(value: ts.Type, { checker, shieldTypes }: ShieldWriter): Omit<Site, 'path'> | null {
  const type = readType(value, checker)
  if (checker.getSignaturesOfType(type, ts.SignatureKind.Call).length > 0) return { callable: value, shields: [] }
  const marker = checker.getPropertiesOfType(type).find((property) => property.escapedName === shieldTypes.markerName)
  if (marker) return { shields: checker.getPropertiesOfType(checker.getTypeOfSymbol(marker)) }
  return null
}

/** Only of tuples, mapped types and anonymous objects: named types and arrays have no nested shields. */
function readInside(value: ts.Type, checker: ts.TypeChecker): { segment: string; inside: ts.Type }[] {
  const inside = checker.getNonNullableType(getMember(value, 'inside', checker))
  if (isTuple(inside, checker)) {
    return checker.getTypeArguments(inside).map((element, i) => ({ segment: String(i), inside: element }))
  }
  if (!isAnonymousOrMapped(readType(value, checker))) return []
  return checker
    .getPropertiesOfType(inside)
    .map((property) => ({ segment: property.name, inside: checker.getTypeOfSymbol(property) }))
}

/** `onProgress?: () => void` is `undefined` or a function: this is the function. */
function readType(value: ts.Type, checker: ts.TypeChecker): ts.Type {
  return checker.getNonNullableType(getMember(value, 'type', checker))
}

function isAnonymousOrMapped(type: ts.Type): boolean {
  if (!isObjectType(type)) return false
  return (type.objectFlags & (ts.ObjectFlags.Anonymous | ts.ObjectFlags.Mapped)) !== 0
}

function writeSites(sites: Site[], writer: ShieldWriter, writeCallable: (callable: ts.Type) => string): string {
  const entries = sites.map(({ path, callable, shields }) => {
    const validators = shields.map(
      (shield) => `${shield.name}: [${writer.write(writer.checker.getTypeOfSymbol(shield))}]`,
    )
    if (callable) validators.push(writeCallable(callable))
    return `${JSON.stringify(path)}: { ${validators.join(', ')} }`
  })
  return entries.join(', ')
}
