export { RuleAbort, pageRule, assertAllowed, warnPresenceNotDeclared, PAGE_ACTIONS }
export type { Actor, PermissionsOwner }

import { Abort } from 'telefunc'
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

/** What the rule of each action is handed. */
type RuleArguments = {
  join: Parameters<JoinRule>
  publish: Parameters<PublishRule>
  send: Parameters<SendRule>
  meta: Parameters<MetaRule>
  presence: Parameters<PresenceRule>
}
type PageAction = keyof RuleArguments
type Allowed = { [Action in PageAction]?: boolean | ((...args: RuleArguments[Action]) => unknown) }

const PAGE_ACTIONS = ['join', 'publish', 'send', 'meta', 'presence'] as const satisfies readonly PageAction[]

/** What a page calls for each action, as its refusal names it. */
const CALLS: Record<PageAction, string> = {
  join: 'room.join()',
  publish: 'me.publish() or me.publishBinary()',
  send: 'me.send()',
  meta: 'room.join() with nonempty meta, me.setMeta() or me.updateMeta()',
  presence: 'me.setPresence() or me.updatePresence()',
}

/** Only a rule's Abort ends the call. A private message's recipient can also reply with one. */
class RuleAbort {
  constructor(readonly error: ReturnType<typeof Abort>) {}
}

/** What asks the rule of `actor`'s `action` and throws unless it answers `true`, null where the action is allowed
 *  without one. Throws where it isn't allowed. */
function pageRule<Action extends PageAction>(
  owner: PermissionsOwner,
  action: Action,
  actor: Actor,
): ((...args: RuleArguments[Action]) => Promise<void>) | null {
  if (actor === 'server') return null
  const { roomId, permissions } = owner
  const declared: Allowed = permissions ?? {}
  const allowed = declared[action]
  if (allowed === true) return null
  if (allowed === undefined) throw new RoomError('NOT_ALLOWED', notDeclared(roomId, action))
  if (allowed === false) throw refused(roomId, action)
  return async (...args) => {
    try {
      assertAllowed(owner, action, await allowed(...args))
    } catch (err) {
      if (err instanceof Abort) throw new RuleAbort(err)
      throw err
    }
  }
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
    `doesn't allow it: call Room.allow(room, { ${action}: true }) there, on the room it returned or called join() on, ` +
    `or give ${action} a function that returns true for what you allow`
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
