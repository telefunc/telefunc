export { watcherOf }
export type { Watcher }

import type { Query, QueryClient } from '@tanstack/query-core'
import { processWide } from '../../util/processWide.js'
import { WatchedQuery, type Fetching } from './watchedQuery.js'

/** What the fetches of one `QueryClient` hand their `Live`s to, whichever copy of this package made it. Kept per
 *  client, not per `watch()` call: `queryFn: watch(onGetTodos)` makes a new function on each render. */
type Watcher = { start(query: Query, signal: AbortSignal): Fetching }
const watchers = processWide('tanstackWatchers', () => new WeakMap<QueryClient, Watcher>())

function watcherOf(client: QueryClient): Watcher {
  let watcher = watchers.get(client)
  if (!watcher) {
    watcher = watcherFor(client)
    watchers.set(client, watcher)
  }
  return watcher
}

function watcherFor(client: QueryClient): Watcher {
  const watched = new Map<Query, WatchedQuery>()
  client.getQueryCache().subscribe((event) => {
    watched.get(event.query)?.onCacheEvent(event)
    if (event.type === 'removed') watched.delete(event.query)
  })
  client.getMutationCache().subscribe(() => {
    for (const query of watched.values()) query.onMutationEvent()
  })
  return {
    start(query, signal) {
      let own = watched.get(query)
      if (!own) {
        own = new WatchedQuery(query, client)
        watched.set(query, own)
      }
      return own.start(signal)
    },
  }
}
