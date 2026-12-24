// The test's calls to the server's backend routes (backendTestControl.ts): what the shared Redis holds, the faults a test
// makes on it, and the in-memory backend's faults.
export { failBackend, dropRedisConnections, getRedisChannels, getRedisKeys, snapshotRedis, rewindRedis, moveRedisSlot }

import { getServerUrl } from '@brillout/test-e2e'
import type { BackendFault } from './failing-backend'
import { fieldOf, listOf, numberAt, textAt, textListOf } from '../checked'

/** The server's store fails the call, or drops the message, `fault` names (failing-backend.ts). */
async function failBackend(fault: BackendFault) {
  const resp = await fetch(`${getServerUrl()}/api/backend/fault`, { method: 'POST', body: JSON.stringify(fault) })
  if (!resp.ok) throw new Error(`failBackend() failed: ${await resp.text()}`)
}

/** Drops every connection to the stack's Redis, as a failover or a network cut does. */
async function dropRedisConnections() {
  const resp = await fetch(`${getServerUrl()}/api/redis/drop-connections`, { method: 'POST' })
  const dropped = numberAt(await resp.json(), 'dropped')
  if (dropped === 0) throw new Error('dropRedisConnections() found no connection to drop')
}

/** The Pub/Sub channels some connection to the stack's Redis subscribes to, matching a glob pattern. */
async function getRedisChannels(pattern: string): Promise<string[]> {
  const resp = await fetch(`${getServerUrl()}/api/redis/channels?pattern=${encodeURIComponent(pattern)}`)
  return textListOf(fieldOf(await resp.json(), 'channels'))
}

/** The keys in the stack's Redis matching a glob pattern, each with its time to live in ms (-1: none). */
async function getRedisKeys(pattern: string): Promise<{ key: string; ttl: number }[]> {
  const resp = await fetch(`${getServerUrl()}/api/redis/keys?pattern=${encodeURIComponent(pattern)}`)
  return listOf(fieldOf(await resp.json(), 'keys')).map((entry) => ({
    key: textAt(entry, 'key'),
    ttl: numberAt(entry, 'ttl'),
  }))
}

type RedisSnapshot = unknown

async function snapshotRedis(): Promise<RedisSnapshot> {
  const resp = await fetch(`${getServerUrl()}/api/redis/snapshot`)
  return fieldOf(await resp.json(), 'snapshot')
}

/** Rewinds the stack's Redis to a snapshot and drops every connection, as a failover onto a replica that missed the
 *  writes since does. */
async function rewindRedis(snapshot: RedisSnapshot) {
  const resp = await fetch(`${getServerUrl()}/api/redis/restore`, {
    method: 'POST',
    headers: { 'content-type': 'application/json' },
    body: JSON.stringify({ snapshot }),
  })
  if (!resp.ok) throw new Error(`rewindRedis() failed: ${await resp.text()}`)
  await dropRedisConnections()
}

/** Redis Cluster: moves the slot of `key` to another master one key at a time, as a reshard does. */
async function moveRedisSlot(key: string) {
  const resp = await fetch(`${getServerUrl()}/api/redis/move-slot?key=${encodeURIComponent(key)}`, { method: 'POST' })
  if (!resp.ok) throw new Error(`moveRedisSlot() failed: ${await resp.text()}`)
  return { moved: numberAt(await resp.json(), 'moved') }
}
