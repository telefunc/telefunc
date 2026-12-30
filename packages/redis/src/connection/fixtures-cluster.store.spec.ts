// The store specs' fixtures on a Cluster of three primaries with a replica each, on Redis and Valkey: Room and
// Broadcast work, the backend's commands and subscriber each on its role's endpoints.
import { afterAll, describe, expect, it } from 'vitest'
import { Room } from '@telefunc/room'
import { shardedClusterRows } from '../../test/cluster.js'
import { carriers, delivered } from '../../test/endpoints.js'
import { runs, STORES } from '../../test/stores.js'

const rows = shardedClusterRows()
afterAll(() => rows.end())

describe.runIf(runs)("the store specs' fixtures on a Cluster", () => {
  for (const [i, store] of STORES.entries()) {
    it(`${store.name}: a Cluster of three primaries with a replica each serves Room and Broadcast`, async () => {
      const at = await rows.reached(store)
      const created = await Room.create(`fixtures-cluster-${i}`).then(() => 'resolved', String)
      const listed = (await Room.list()).some(({ id }) => id === `fixtures-cluster-${i}`)
      const messages = await delivered(`fixtures-cluster-${i}`)
      const subscribes = {
        commands: carriers(
          at.ends.map(({ command }) => command),
          'subscribe',
        ).length,
        subscribers: carriers(
          at.ends.map(({ subscriber }) => subscriber),
          'subscribe',
        ).length,
      }

      expect({
        created,
        listed,
        messages,
        subscribed: subscribes.commands === 0 && subscribes.subscribers > 0,
      }).toEqual({
        created: 'resolved',
        listed: true,
        messages: ['one'],
        subscribed: true,
      })
    }, 240_000)
  }
})
