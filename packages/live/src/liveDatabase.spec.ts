// Two hosts of one database, as two session Durable Objects of one isolate are: each runs its calls with a channel mux
// of its own in context, as the Cloudflare adapter's session scope does.

import { runWithContext } from './test/context.js'
// Creates telefunc's context state, which `runWithContext()` puts its async store in.
import 'telefunc'
import { describe, expect, it } from 'vitest'
import type { Catalog } from './catalog.js'
import { type Engine, LiveDatabase } from './liveDatabase.js'

function onHost<T>(id: string, call: () => T): T {
  return runWithContext({ [Symbol.for('telefunc.channelMux')]: { hostId: id, hostLocals: new Map() } }, call)
}

describe('a catalog load', () => {
  it("isn't waited for by another host: one reset during it never settles it", async () => {
    const catalog = { role: 'app', access: new Map(), database: 'shop' } as unknown as Catalog
    const engine = {
      async loadCatalog(query: (text: string) => Promise<string>) {
        await query('the catalog query')
        return catalog
      },
    } as Engine
    const live = new LiveDatabase({}, engine)
    void onHost('reset', () => live.ready(() => new Promise<string>(() => {})))
    await onHost('other', () => live.ready(async () => ''))
    expect(live.isReady()).toBe(true)
  })
})
