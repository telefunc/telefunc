export { getAt }

import { assert } from './assert.js'

/** `items[i]`, where there is one for sure */
function getAt<Item>(items: readonly Item[], i: number): Item {
  const item = items[i]
  assert(item !== undefined)
  return item
}
