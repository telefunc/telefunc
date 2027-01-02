export { RoomChecks }

import { isShieldValidationError, type ValueShield } from 'telefunc'
import { checkSchema, handleCallbackBug, isPromise, mapMaybePromise } from 'telefunc/__internal'
import { freezeMeta } from '../shared/freezeMeta.js'
import { isRecord, ownDelivered, ownMetadata } from '../shared/arguments.js'
import type { ParticipantMeta, PresenceState, RoomSchema } from '../types.js'
import { assertUsage } from '../utils/assert.js'
import { assertIsNotBrowser } from '../utils/assertIsNotBrowser.js'
assertIsNotBrowser()

/** What one handle accepts. The plugin checks the values the schemas produce. */
class RoomChecks {
  constructor(
    readonly schema: RoomSchema = {},
    readonly types?: ValueShield,
  ) {}

  forJoin(types?: ValueShield): RoomChecks {
    if (this.types || !types) return this
    return new RoomChecks(this.schema, types)
  }

  message(value: unknown): unknown {
    if (!this.schema.message) return this.checkTypes('data', value)
    const parsed = checkSchema(this.schema.message, value, 'a room message')
    return mapMaybePromise(parsed, (data) => this.checkTypes('data', data))
  }

  private checkTypes<T>(name: string, value: T): T {
    if (this.types) return this.types.check(name, value)
    return value
  }

  async meta(meta: ParticipantMeta): Promise<ParticipantMeta> {
    if (this.schema.meta) {
      const parsed = await checkSchema(this.schema.meta, ownDelivered(meta), 'participant metadata')
      assertUsage(isRecord(parsed), 'Room schema.meta should return an object')
      meta = ownMetadata(parsed)
    }
    return freezeMeta(this.checkTypes('meta', meta))
  }

  /** Like a refusal by the presence rule, a refusal here leaves the last presence in place. */
  presence(state: PresenceState): PresenceState | undefined {
    try {
      if (this.schema.presence) {
        const parsed = checkSchema(this.schema.presence, ownDelivered(state), 'participant presence')
        if (isPromise(parsed)) {
          void parsed.catch(handleCallbackBug)
          assertUsage(false, 'Room schema.presence must validate synchronously')
        }
        assertUsage(isRecord(parsed), 'Room schema.presence should return an object')
        state = ownDelivered(parsed)
      }
      return this.checkTypes('presence', state)
    } catch (error) {
      if (isShieldValidationError(error)) return undefined
      throw error
    }
  }
}
