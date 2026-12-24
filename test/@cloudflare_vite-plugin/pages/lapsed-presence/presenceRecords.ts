export { LAPSED_PRESENCE_REFUSED_FOR_MS, LAPSED_PRESENCE_RECORDED_AGAIN_WITHIN_MS, lapsedPresences }

import { LEASE_CALL_DEADLINE_MS, LEASE_RENEW_EVERY_MS } from 'telefunc/__internal'

/** Test-only: how long a `lapsed-presence:` key's authority refuses its subscriber's refreshes under the lease it first
 *  recorded: past the presence's 90 s (`LEASE_TTL_MS`), so that lease lapses (see +server.ts). */
const LAPSED_PRESENCE_REFUSED_FOR_MS = 100_000

/** The latest a `lapsed-presence:` subscriber's presence is recorded again, from when its
 *  subscription is up. Its session's refresh timer starts then and ticks every
 *  `LEASE_RENEW_EVERY_MS`. The first tick once the authority's refusals end renews, by a
 *  call waited on for `LEASE_RENEW_EVERY_MS`, finds the presence lapsed, and holds it
 *  again, by a call waited on for `LEASE_CALL_DEADLINE_MS`. */
const LAPSED_PRESENCE_RECORDED_AGAIN_WITHIN_MS =
  Math.ceil(LAPSED_PRESENCE_REFUSED_FOR_MS / LEASE_RENEW_EVERY_MS) * LEASE_RENEW_EVERY_MS +
  LEASE_RENEW_EVERY_MS +
  LEASE_CALL_DEADLINE_MS

/** Test-only: each `lapsed-presence:` key's first recorded presence: its lease, when it was recorded, and whether a
 *  later hold under that lease recorded it again once the refusals ended (see +server.ts). */
const lapsedPresences = new Map<string, { lease: string; recordedAt: number; rerecorded: boolean }>()
