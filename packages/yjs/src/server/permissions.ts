export { askRule }
export type { Answer, DocPermissions, EditRule }

import { Abort } from 'telefunc'
import { handleCallbackBug, withoutContext } from 'telefunc/__internal'
import type * as Y from 'yjs'
import { assertUsage } from '../shared/assertUsage.js'

/** Runs on the server: return `true` to allow it. */
type Rule = () => boolean | Promise<boolean>
/** As a `Rule`. `after` is the doc with the change, only to read. */
type EditRule = (edit: { after: Y.Doc }) => boolean | Promise<boolean>

/** What a rule answered: the `Abort` it threw ends the call. */
type Answer = boolean | ReturnType<typeof Abort>

/** What a page may do with the doc it's returned. */
type DocPermissions = {
  /** Change the doc. A function runs before each of the page's changes is applied: read in `after` what the doc would
   *  be with it. A change that isn't allowed is undone on the page. */
  edit?: boolean | EditRule
  /** Keep getting the doc's changes. The function runs before changes are sent to the page: the doc closes there once
   *  it refuses. */
  read?: Rule
}

/** A rule that throws allows nothing. */
async function askRule(rule: Rule): Promise<Answer> {
  try {
    const isAllowed = await withoutContext(async () => await rule())
    assertUsage(typeof isAllowed === 'boolean', 'A function of Doc.allow() should return true or false')
    return isAllowed
  } catch (err) {
    if (err instanceof Abort) return err
    handleCallbackBug(err)
    return false
  }
}
