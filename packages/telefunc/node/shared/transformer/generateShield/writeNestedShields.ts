export { writeReturnShields, writeArgumentShields }

import { ts } from 'ts-morph'
import { toPathKey } from '../../../../utils/pathKey.js'
import { getMember } from './getMember.js'
import { isTuple, MAX_TYPES, type ShieldWriter } from './ShieldWriter.js'

/** A value that passes data later on: a function, or an object whose type has a `[TELEFUNC_SHIELDS]` property.
 *  `callable` is the `__telefunc_Type` of the function. */
type Site = { path: string; callable?: ts.Type; shields: ts.Symbol[] }
/** Where a `Site` can be: `parents` are the types around it. */
type Place = { value: ts.Type; segments: string[]; parents: ts.Type[] }

/** The shields of what a telefunction returns: they check the arguments that the client passes to a returned function. */
function writeReturnShields(telefunction: ts.Type, writer: ShieldWriter): string {
  const sites = findSites(getMember(telefunction, 'result', writer.checker), writer)
  return writeSites(sites, writer, (callable) => `args: ${writer.writeParameters(callable)}`)
}

/** The shields of a telefunction's arguments: they check what a function passed by the client returns. */
function writeArgumentShields(telefunction: ts.Type, writer: ShieldWriter): string {
  const { checker } = writer
  const sites = findSites(getMember(telefunction, 'parameters', checker), writer)
  return writeSites(sites, writer, (callable) => {
    const result = getMember(callable, 'result', checker)
    return `return: [${writer.write(getMember(result, 'type', checker))}]`
  })
}

/** Descends into tuples, mapped types and anonymous objects only: named types and arrays have no nested shields.
 *  `root` is a `__telefunc_Type`. */
function findSites(root: ts.Type, writer: ShieldWriter): Site[] {
  const { checker, shieldTypes } = writer
  const sites: Site[] = []
  const places: Place[] = [{ value: root, segments: [], parents: [] }]
  // This loop also goes over what it adds to `places`
  for (const [index, { value, segments, parents }] of places.entries()) {
    if (index === MAX_TYPES) {
      writer.isIncomplete = true
      break
    }
    // `onProgress?: () => void` is `undefined` or a function
    const type = checker.getNonNullableType(getMember(value, 'type', checker))
    const isCallable = checker.getSignaturesOfType(type, ts.SignatureKind.Call).length > 0
    if (isCallable) {
      sites.push({ path: toPathKey(segments), callable: value, shields: [] })
      continue
    }
    const marker = checker.getPropertiesOfType(type).find((property) => property.escapedName === shieldTypes.markerName)
    if (marker) {
      const shields = checker.getPropertiesOfType(checker.getTypeOfSymbol(marker))
      sites.push({ path: toPathKey(segments), shields })
      continue
    }
    // The type contains itself
    if (parents.includes(type)) continue
    const inside = checker.getNonNullableType(getMember(value, 'inside', checker))
    for (const { name, child } of getChildren(type, inside, checker)) {
      places.push({ value: child, segments: [...segments, name], parents: [...parents, type] })
    }
  }
  return sites
}

/** `inside` is the type with a `__telefunc_Type` in place of each element or property. */
function getChildren(type: ts.Type, inside: ts.Type, checker: ts.TypeChecker): { name: string; child: ts.Type }[] {
  if (isTuple(inside, checker)) {
    return checker.getTypeArguments(inside).map((child, i) => ({ name: String(i), child }))
  }
  if (!isAnonymousOrMapped(type)) return []
  return checker
    .getPropertiesOfType(inside)
    .map((property) => ({ name: property.name, child: checker.getTypeOfSymbol(property) }))
}

function isAnonymousOrMapped(type: ts.Type): boolean {
  if (!isObjectType(type)) return false
  return (type.objectFlags & (ts.ObjectFlags.Anonymous | ts.ObjectFlags.Mapped)) !== 0
}

function isObjectType(type: ts.Type): type is ts.ObjectType {
  return (type.flags & ts.TypeFlags.Object) !== 0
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
