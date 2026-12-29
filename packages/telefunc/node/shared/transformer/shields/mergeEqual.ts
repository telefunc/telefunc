export { mergeEqual }

import type { Entry, Ref } from '../../../server/shield/types/TypeTable.js'
import type { ShieldTable } from './linkTable.js'
import { replaceRefs } from './refs.js'

/** Enough for the types of an app: merging the parts of two types makes the types equal, for the next round to merge. */
const MAX_ROUNDS = 10

/** Types with the same content become one: it halves the table of most files. */
function mergeEqual(table: ShieldTable): ShieldTable {
  let merged = table
  for (let round = 0; round < MAX_ROUNDS; round++) {
    const { length } = merged.entries
    merged = mergeOnce(merged)
    if (merged.entries.length === length) break
  }
  return merged
}

function mergeOnce({ entries, telefunctions }: ShieldTable): ShieldTable {
  const places = new Map<string, number>()
  const kept: Entry[] = []
  const moved = entries.map((entry) => {
    const content = JSON.stringify(entry)
    const place = places.get(content) ?? kept.length
    if (place === kept.length) kept.push(entry)
    places.set(content, place)
    return place
  })
  const replace = (ref: Ref): Ref => {
    if (typeof ref === 'string') return ref
    return moved[ref] ?? ref
  }
  return {
    entries: kept.map((entry) => replaceRefs(entry, replace)),
    telefunctions: new Map([...telefunctions].map(([name, ref]) => [name, replace(ref)])),
  }
}
