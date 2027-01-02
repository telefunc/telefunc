export { RoomChecks }

import { isShieldValidationError, type ValueShield } from 'telefunc'
import { assertSchema, checkSchema, isPromise, handleCallbackBug, mapMaybePromise } from 'telefunc/__internal'
import { freezeMeta } from '../shared/freezeMeta.js'
import { assertKnownOptions, isRecord, ownMetadata } from '../shared/arguments.js'
import type { ParticipantMeta, PresenceState, RoomSchema } from '../types.js'
import { assertUsage } from '../utils/assert.js'
import { assertIsNotBrowser } from '../utils/assertIsNotBrowser.js'
assertIsNotBrowser()

/** What one handle accepts. The plugin checks the values the schemas produce. */
class RoomChecks {
  static readonly empty = new RoomChecks({})

  private constructor(
    readonly schema: RoomSchema,
    private readonly types: ValueShield[] = [],
  ) {}

  static from(schema: RoomSchema | undefined): RoomChecks {
    if (schema === undefined) return RoomChecks.empty
    assertUsage(isRecord(schema), 'Room options.schema should be an object')
    assertKnownOptions(schema, ['message', 'presence', 'meta'], 'Room schema')
    for (const [name, field] of Object.entries(schema)) assertSchema(field, `Room schema.${name}`)
    return new RoomChecks({ ...schema })
  }

  withTypes(shield: ValueShield): RoomChecks {
    // A helper can return the same room on every call.
    for (const known of this.types) {
      if (['data', 'meta', 'presence'].every((name) => known.getType(name) === shield.getType(name))) return this
    }
    return new RoomChecks(this.schema, [...this.types, shield])
  }

  message(value: unknown): unknown {
    if (!this.schema.message) return this.checkTypes('data', value)
    const parsed = checkSchema(this.schema.message, value, 'a room message')
    return mapMaybePromise(parsed, (data) => this.checkTypes('data', data))
  }

  private checkTypes<T>(name: string, value: T): T {
    for (const shield of this.types) value = shield.check(name, value)
    return value
  }

  get checksMeta(): boolean {
    return this.schema.meta !== undefined || this.types.some((shield) => shield.has('meta'))
  }

  async meta(meta: ParticipantMeta): Promise<ParticipantMeta> {
    if (this.schema.meta) {
      const parsed = await checkSchema(this.schema.meta, meta, 'participant metadata')
      assertUsage(isRecord(parsed), 'Room schema.meta should return an object')
      meta = ownMetadata(parsed)
    }
    return freezeMeta(this.checkTypes('meta', meta))
  }

  /** Like a refusal by the presence rule, a refusal here leaves the last presence in place. */
  presence(state: PresenceState): PresenceState | undefined {
    try {
      if (this.schema.presence) {
        const parsed = checkSchema(this.schema.presence, state, 'participant presence')
        if (isPromise(parsed)) {
          void parsed.catch(handleCallbackBug)
          assertUsage(false, 'Room schema.presence must validate synchronously')
        }
        assertUsage(isRecord(parsed), 'Room schema.presence should return an object')
        state = ownMetadata(parsed)
      }
      return freezeMeta(this.checkTypes('presence', state))
    } catch (error) {
      if (isShieldValidationError(error)) return undefined
      throw error
    }
  }
}
