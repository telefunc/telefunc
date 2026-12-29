export { getRefs, replaceRefs }

import type { Entry, Ref } from '../../../server/shield/types/TypeTable.js'

/** The types that `entry` refers to */
function getRefs(entry: Entry): Ref[] {
  const refs: Ref[] = []
  replaceRefs(entry, (ref) => {
    refs.push(ref)
    return ref
  })
  return refs
}

/** `entry` with `replace(ref)` instead of each type that it refers to */
function replaceRefs(entry: Entry, replace: (ref: Ref) => Ref): Entry {
  switch (entry[0]) {
    case 'object': {
      const [kind, fields, ...indexes] = entry
      return [
        kind,
        replaceFields(fields, replace),
        ...indexes.map(([key, value]) => pair(replace(key), replace(value))),
      ]
    }
    case 'list': {
      const [kind, first, rest, last = []] = entry
      if (rest === undefined) return [kind, first.map(replace)]
      return [kind, first.map(replace), replace(rest), last.map(replace)]
    }
    case 'map':
      return ['map', replace(entry[1]), replace(entry[2])]
    case 'set':
      return ['set', replace(entry[1])]
    case 'union': {
      const [kind, ...members] = entry
      return [kind, ...members.map(replace)]
    }
    case 'live':
      return ['live', entry[1], replaceFields(entry[2], replace)]
    default:
      return entry
  }
}

function replaceFields(fields: Record<string, Ref>, replace: (ref: Ref) => Ref): Record<string, Ref> {
  return Object.fromEntries(Object.entries(fields).map(([name, ref]) => [name, replace(ref)]))
}

function pair(key: Ref, value: Ref): [Ref, Ref] {
  return [key, value]
}
