export { allow, settlePermissions, assertUsage, PERMISSIONS }
export type { AllowedDoc, DocPermissions, Rule }

import type * as Y from 'yjs'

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

// On the doc itself, as an app and a library of its may each load a copy of this package
const PERMISSIONS = Symbol.for('telefunc.yjs.permissions')
/** `null` until `Doc.allow()` is called. */
type AllowedDoc = Y.Doc & { [PERMISSIONS]?: DocPermissions | null }

function allow(doc: AllowedDoc, { edit, read }: DocPermissions): void {
  assertUsage(
    edit === undefined || typeof edit === 'boolean' || typeof edit === 'function',
    'Doc.allow() edit should be a boolean or a function',
  )
  assertUsage(read === undefined || typeof read === 'function', 'Doc.allow() read should be a function')
  assertUsage(
    !doc[PERMISSIONS],
    'Call Doc.allow() once, before you return the doc: make a `new Doc(id)` in each call of your telefunction',
  )
  doc[PERMISSIONS] = { edit, read }
}

/** What the page that is returned `doc` may do, which a later `Doc.allow()` can't change. */
function settlePermissions(doc: AllowedDoc): DocPermissions {
  assertUsage(doc[PERMISSIONS] !== undefined, 'Return a `new Doc(id)` of `@telefunc/yjs` instead of a `new Y.Doc()`')
  doc[PERMISSIONS] ??= {}
  return doc[PERMISSIONS]
}

function assertUsage(condition: boolean, message: string): asserts condition {
  if (!condition) throw new Error(`[@telefunc/yjs][Wrong Usage] ${message}`)
}
