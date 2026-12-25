export { pageRule, assertAllowed, warnPresenceNotDeclared, PAGE_ACTIONS }
export type { Actor, PermissionsOwner }

import { assertUsage, assertWarning } from '../utils/assert.js'
import { assertIsNotBrowser } from '../utils/assertIsNotBrowser.js'
import { getGlobalObject } from '../utils/getGlobalObject.js'
import { RoomError } from '../shared/errors.js'
import type { JoinRule, MetaRule, PresenceRule, PublishRule, RoomPermissions, SendRule } from '../types.js'
assertIsNotBrowser()

/** Who makes a write: a page, which `Room.allow()` binds, or server code, which it doesn't. */
type Actor = 'page' | 'server'

/** The handle a page acts through. */
type PermissionsOwner = {
  readonly roomId: string
  /** What `Room.allow()` was given: null, before it is called, allows a page nothing. */
  readonly permissions: RoomPermissions | null
}

type PageRules = {
  join: JoinRule
  publish: PublishRule
  send: SendRule
  meta: MetaRule
  presence: PresenceRule
}
type PageAction = keyof PageRules
type Allowed = { [Action in PageAction]?: boolean | PageRules[Action] }

const PAGE_ACTIONS = ['join', 'publish', 'send', 'meta', 'presence'] as const satisfies readonly PageAction[]

/** What a page calls for each action, as its refusal names it. */
const CALLS: Record<PageAction, string> = {
  join: 'room.join()',
  publish: 'me.publish() or me.publishBinary()',
  send: 'me.send()',
  meta: 'me.setMeta() or me.updateMeta()',
  presence: 'me.setPresence() or me.updatePresence()',
}

/** The rule to ask before `actor`'s `action`, null where it is allowed without one. Throws where it isn't allowed. */
function pageRule<Action extends PageAction>(
  { roomId, permissions }: PermissionsOwner,
  action: Action,
  actor: Actor,
): PageRules[Action] | null {
  if (actor === 'server') return null
  const declared: Allowed = permissions ?? {}
  const allowed: boolean | PageRules[Action] | undefined = declared[action]
  if (allowed === true) return null
  if (allowed === undefined) throw new RoomError('NOT_ALLOWED', notDeclared(roomId, action))
  if (allowed === false) throw refused(roomId, action)
  return allowed
}

/** Refuses unless `answer`, what the rule of `action` answered, is `true`. */
function assertAllowed({ roomId }: PermissionsOwner, action: PageAction, answer: unknown): void {
  if (answer === true) return
  assertUsage(answer === false, `Room.allow() ${action}() should return true or false`)
  throw refused(roomId, action)
}

/** Said on the server, once: a presence has no answer that could refuse it. */
function warnPresenceNotDeclared(roomId: string): void {
  assertWarning(globalObject.warnedOfPresence, notDeclared(roomId, 'presence'))
  globalObject.warnedOfPresence = true
}

function refused(roomId: string, action: PageAction): RoomError {
  return new RoomError('NOT_ALLOWED', `Not allowed in room ${roomId}: ${CALLS[action]}`)
}

function notDeclared(roomId: string, action: PageAction): string {
  return (
    `A page called ${CALLS[action]} in room ${roomId}, but the telefunction that returned the room or its participant ` +
    `doesn't allow it: call Room.allow(room, { ${action}: true }) there, or give ${action} a function that returns ` +
    'true for what you allow'
  )
}

function createGlobalObject() {
  return { warnedOfPresence: false }
}
declare module '../utils/getGlobalObject.js' {
  interface GlobalObjects {
    'server/PageRules.ts': ReturnType<typeof createGlobalObject>
  }
}
const globalObject = getGlobalObject('server/PageRules.ts', createGlobalObject)
