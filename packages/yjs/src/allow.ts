export { allow, settlePermissions, assertUsage }
export type { DocPermissions, Rule }

import type * as Y from 'yjs'

/** Runs on the server: return `true` to allow it, or throw `Abort()`. */
type Rule = () => boolean | Promise<boolean>

/** What a page may do with the doc it is returned. A refusal closes the doc on that page. */
type DocPermissions = {
  /** Get the doc's changes. A function runs before changes are sent to the page. */
  read: true | Rule
  /** Change the doc. A function runs before each of the page's changes is applied. Left out, the page's changes are
   *  ignored. */
  edit?: boolean | Rule
}

// On the doc itself, as an app and a library of its may each load a copy of this package
const PERMISSIONS = Symbol.for('telefunc.yjs.permissions')
type AllowedDoc = Y.Doc & { [PERMISSIONS]?: DocPermissions }

const FULL_ACCESS: DocPermissions = { read: true, edit: true }

/** Says what the page you return `doc` to may do: call it before you return `doc`. Without it, the page may read and
 *  edit. */
function allow(doc: Y.Doc, permissions: DocPermissions): void {
  const allowed: AllowedDoc = doc
  const { read, edit } = permissions
  assertUsage(read === true || typeof read === 'function', '`read` should be `true` or a function')
  assertUsage(
    edit === undefined || typeof edit === 'boolean' || typeof edit === 'function',
    '`edit` should be a boolean or a function',
  )
  assertUsage(
    !allowed[PERMISSIONS],
    'call it once, before you return the doc: give each call of your telefunction a `new Y.Doc({ guid })` of its own',
  )
  allowed[PERMISSIONS] = { read, edit }
}

/** What the page that is returned `doc` may do, which a later `allow()` can't change. */
function settlePermissions(doc: AllowedDoc): DocPermissions {
  doc[PERMISSIONS] ??= FULL_ACCESS
  return doc[PERMISSIONS]
}

function assertUsage(condition: boolean, message: string): void {
  if (!condition) throw new Error(`[@telefunc/yjs][Wrong Usage] allow(): ${message}`)
}
