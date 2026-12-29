export { askRule }
export type { DocPermissions, Rule }

import { Abort } from 'telefunc'
import { handleCallbackBug } from 'telefunc/__internal'
import { assertUsage } from '../shared/assertUsage.js'
import { withoutContext } from './withoutContext.js'

/** Runs on the server: return `true` to allow it. */
type Rule = () => boolean | Promise<boolean>

/** What a page may do with the doc it's returned. */
type DocPermissions = {
  /** Change the doc. A function runs before each of the page's changes is applied. A change that isn't allowed is
   *  undone on the page. */
  edit?: boolean | Rule
  /** Keep getting the doc's changes. The function runs before changes are sent to the page: the doc closes there once
   *  it refuses. */
  read?: Rule
}

/** A rule that throws allows nothing. */
async function askRule(rule: Rule): Promise<{ isAllowed: boolean; abortValue?: unknown }> {
  try {
    const isAllowed = await withoutContext(rule)
    assertUsage(typeof isAllowed === 'boolean', 'A function of Doc.allow() should return true or false')
    return { isAllowed }
  } catch (err) {
    if (err instanceof Abort) return { isAllowed: false, abortValue: err.abortValue }
    handleCallbackBug(err)
    return { isAllowed: false }
  }
}
