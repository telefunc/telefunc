export { RoomChecks }

import { isShieldValidationError, type ValueShield } from 'telefunc'
import { checkMessage, checkSchema, checkSyncSchema, throwValidationError } from 'telefunc/__internal'
import type { Actor } from './PageRules.js'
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
    private readonly metaTypes: ValueShield | null = types ?? null,
  ) {}

  withFallback(types?: ValueShield): RoomChecks {
    if (!types) return this
    const combined = this.types?.withFallback(types) ?? types
    let metaTypes = combined
    if (this.metaTypes !== this.types) metaTypes = this.metaTypes?.withFallback(types) ?? types
    return new RoomChecks(this.schema, combined, metaTypes)
  }

  forHost(types?: ValueShield): RoomChecks {
    const { message, presence } = this.schema
    return new RoomChecks({ message, presence }, this.types, types ?? null)
  }

  get checksMeta() {
    return this.schema.meta !== undefined || this.metaTypes?.has('meta') === true
  }

  message(sender: Actor, value: unknown): unknown {
    return checkMessage(sender, this.types, 'data', value, this.schema.message)
  }

  async meta(sender: Actor, meta: ParticipantMeta): Promise<ParticipantMeta> {
    try {
      if (this.schema.meta) {
        const parsed = await checkSchema(this.schema.meta, ownDelivered(meta), 'participant metadata')
        assertUsage(isRecord(parsed), 'Room schema.meta should return an object')
        meta = ownMetadata(parsed)
      }
      if (this.metaTypes) meta = this.metaTypes.check('meta', meta)
      return freezeMeta(meta)
    } catch (error) {
      throwValidationError(sender, error)
    }
  }

  /** Like a refusal by the presence rule, a refusal here leaves the last presence in place. */
  presence(state: PresenceState): PresenceState | undefined {
    try {
      if (this.schema.presence) {
        const parsed = checkSyncSchema(this.schema.presence, ownDelivered(state), 'participant presence')
        assertUsage(isRecord(parsed), 'Room schema.presence should return an object')
        state = ownDelivered(parsed)
      }
      if (this.types) state = this.types.check('presence', state)
      return state
    } catch (error) {
      if (isShieldValidationError(error)) return undefined
      throw error
    }
  }
}
