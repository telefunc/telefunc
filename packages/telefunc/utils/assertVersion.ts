export { isVersionMatch }

import { assert } from './assert.js'
import { assertIsNotBrowser } from './assertIsNotBrowser.js'
assertIsNotBrowser()

function isVersionMatch(version: string, minimum: `${number}.${number}.${number}`): boolean {
  const actual = version.split(/[.-]/, 3).map(Number)
  const expected = minimum.split('.').map(Number)
  for (const [i, part] of expected.entries()) {
    const value = actual[i]
    assert(value !== undefined)
    if (value !== part) return value > part
  }
  return true
}
