export { getRefs, replaceRefs }

import type { Entry, Ref } from '../../../server/shield/types/TypeTable.js'

type Fields = Record<string, Ref>
type Replace = (ref: Ref) => Ref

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
function replaceRefs(entry: Entry, replace: Replace): Entry {
  switch (entry.kind) {
    case 'object': {
      const indexes = entry.indexes?.map(({ key, value }) => ({ key: replace(key), value: replace(value) }))
      return { ...entry, fields: replaceFields(entry.fields, replace), indexes }
    }
    case 'list': {
      const list = { ...entry, first: entry.first.map(replace), last: entry.last?.map(replace) }
      if (entry.rest !== undefined) list.rest = replace(entry.rest)
      return list
    }
    case 'map':
      return { ...entry, key: replace(entry.key), value: replace(entry.value) }
    case 'set':
      return { ...entry, item: replace(entry.item) }
    case 'union':
      return { ...entry, members: entry.members.map(replace) }
    case 'live':
      return { ...entry, later: replaceFields(entry.later, replace) }
    default:
      return entry
  }
}

function replaceFields(fields: Fields, replace: Replace): Fields {
  return Object.fromEntries(Object.entries(fields).map(([name, ref]) => [name, replace(ref)]))
}
