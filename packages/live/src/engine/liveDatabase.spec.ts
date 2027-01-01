// Two hosts of one database, as two session Durable Objects of one isolate are: each runs its calls with a channel mux
// of its own in context, as the Cloudflare adapter's session scope does. A `.live()` query on Deno, where telefunc's
// context is gone after the telefunction's first `await`. And a `.live()` query whose `Live` a call drops.

import { WIRE_VERSION } from '../../../telefunc/dist/wire-protocol/constants.js'
import assert from 'node:assert'
import { mkdtempSync, rmSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { DatabaseSync } from 'node:sqlite'
// Installs telefunc's async context, which a host's calls run in.
import { config, REQUEST_CONTEXT, serve, type BroadcastTransport } from 'telefunc'
import { afterAll, describe, expect, it, vi } from 'vitest'
import { catalogOf } from '../dialects/sqlite/catalog/catalogOf.js'
import { catalogQuery } from '../dialects/sqlite/catalog/query.js'
import { liveDatabaseOfFile } from '../drivers/sqlite/nodeSqlite.js'
import type { Rows } from '../core/vocabulary.js'
import { derived, type LiveCell } from '../live/live.js'
import { Router } from '../match/router.js'
import { EXTENSION_NAME } from '../wire/shared.js'
import type { Engine } from './engine.js'
import { LiveDatabase, type LiveOptions } from './liveDatabase.js'
import { readLive } from './liveQuery.js'
import { refusingContext } from '../test/replacerContext.js'
import { requestStore } from '../test/requestStore.js'
import { settled } from '../test/liveRead.js'

function onHost<T>(id: string, call: () => T): T {
  return requestStore.run({ [Symbol.for('telefunc.channelMux')]: { hostId: id, hostLocals: new Map() } }, call)
}

describe('a catalog load', () => {
  it("isn't waited for by another host: one reset during it never settles it", async () => {
    // An empty database's: only waiting for it matters.
    const empty = new DatabaseSync(':memory:')
    const [answer] = Object.values(empty.prepare(catalogQuery(false)).get() ?? {})
    const catalog = catalogOf(String(answer), false)
    empty.close()
    const engine = {
      async loadCatalog(query: (text: string) => Promise<string>) {
        await query('the catalog query')
        return catalog
      },
    } as Engine
    const live = new LiveDatabase({}, engine)
    const neverAnswered = () => new Promise<Rows>(() => {})
    void onHost('reset', () => live.ready({}, neverAnswered))
    await onHost('other', () => live.ready({}, async () => [['']]))
    expect(live.isReady()).toBe(true)
  })
})

const folder = mkdtempSync(join(tmpdir(), 'live-query-'))
const opened: DatabaseSync[] = []
afterAll(() => {
  for (const db of opened) db.close()
  rmSync(folder, { recursive: true, force: true })
})
/** The live reads filed in a router now. */
const routed = new Set<unknown>()
const { add, remove } = Router.prototype
vi.spyOn(Router.prototype, 'add').mockImplementation(function (this: Router, read) {
  routed.add(read)
  return add.call(this, read)
})
vi.spyOn(Router.prototype, 'remove').mockImplementation(function (this: Router, read) {
  routed.delete(read)
  return remove.call(this, read)
})

function open(name: string, options: LiveOptions = {}): DatabaseSync {
  const path = join(folder, `${name}.sqlite`)
  liveDatabaseOfFile(path, options)
  const db = new DatabaseSync(path)
  opened.push(db)
  db.exec("create table t (id integer primary key, x text); insert into t values (1, 'a')")
  return db
}

function readT(db: DatabaseSync, table = 't', onSelect = () => {}): Promise<LiveCell<unknown[]>> {
  return readLive(async () => {
    onSelect()
    return db.prepare(`select * from ${table}`).all()
  }, 'liveDatabaseOfFile()') as Promise<LiveCell<unknown[]>>
}

/** A broker that confirms its listeners once `open()` is called, or refuses them once `refuse()` is. */
function gatedTransport() {
  let open = () => {}
  let refuse = (_err: unknown) => {}
  const opened = new Promise<void>((resolve, reject) => {
    open = resolve
    refuse = reject
  })
  opened.catch(() => {})
  let seq = 0
  const gate = { open, refuse, unsubscribed: 0 }
  const transport: BroadcastTransport = {
    listen: () => ({ opened, unsubscribe: () => gate.unsubscribed++ }),
    listenBinary: () => () => {},
    send: () => ({ seq: ++seq, timestamp: 0 }),
    sendBinary: () => ({ seq: 0, timestamp: 0 }),
  }
  return { transport, gate }
}

describe('a `.live()` query on Deno, after an `await`', () => {
  /** Reads `t` live with no telefunc context, as a telefunction on Deno does after its first `await`, or as SSR does. */
  async function readOnDeno(db: DatabaseSync, onSelect?: () => void): Promise<LiveCell<unknown[]>> {
    const global = globalThis as { Deno?: unknown }
    global.Deno = {}
    try {
      return await readT(db, 't', onSelect)
    } finally {
      delete global.Deno
    }
  }

  it('is recorded, and its reads leave the router once nobody holds its `Live`', async () => {
    const db = open('dropped')
    await readOnDeno(db)
    expect(routed.size).toBe(1)
    await collectGarbage()
    expect(routed.size).toBe(0)
  })

  /** Sends a value derived from a `.live()` query whose own `Live` is dropped, and counts its stale signals. */
  async function sendDerived(db: DatabaseSync): Promise<() => number> {
    const summary = await (async () => {
      const rows = await readOnDeno(db)
      return derived(() => rows.data.length) as LiveCell<number>
    })()
    await collectGarbage()
    expect(routed.size).toBe(1)
    let stale = 0
    summary.onStale(() => stale++)
    summary.send()
    return () => stale
  }

  it('stays watched while a `derived()` of its `Live` is held, and once sent, until the client lets go', async () => {
    const db = open('derived')
    const stale = await sendDerived(db)
    await collectGarbage()
    db.prepare("update t set x = 'b' where id = 1").run()
    await settled()
    expect(stale()).toBe(1)
  })

  it("returns its snapshot at once while its tables' listener isn't confirmed, and is collected if that never happens", async () => {
    const { transport, gate } = gatedTransport()
    let selects = 0
    const db = open('unconfirmed', { transport })
    expect((await readOnDeno(db, () => selects++)).data).toEqual([{ id: 1, x: 'a' }])
    expect(selects).toBe(1)
    await collectGarbage()
    expect([routed.size, gate.unsubscribed]).toEqual([0, 1])
  })

  it('goes stale once sent and its listener is confirmed: the client fetches what it may have missed', async () => {
    const { transport, gate } = gatedTransport()
    let selects = 0
    const rows = await readOnDeno(open('confirmed', { transport }), () => selects++)
    let stale = 0
    rows.onStale(() => stale++)
    rows.send()
    gate.open()
    await settled()
    expect([stale, selects]).toEqual([1, 1])
  })

  it('goes stale once sent and its listener is refused: the client fetches again', async () => {
    const { transport, gate } = gatedTransport()
    const rows = await readOnDeno(open('refused', { transport }))
    let stale = 0
    rows.onStale(() => stale++)
    rows.send()
    gate.refuse(new Error('broker offline'))
    await settled()
    expect(stale).toBe(1)
  })

  it("returns its snapshot when its tables can't be listened to, but sending it fails before a channel opens", async () => {
    const { transport, gate } = gatedTransport()
    gate.refuse(new Error('broker offline'))
    const rows = await readOnDeno(open('offline', { transport }))
    const count = derived(() => rows.data.length) as LiveCell<number>
    expect([rows.data, count.data]).toEqual([[{ id: 1, x: 'a' }], 1])
    await settled()
    expect(routed.size).toBe(0)
    const extension = config.extensions.find((extension) => extension.name === EXTENSION_NAME)
    const [replacer] = extension?.responseTypes ?? []
    assert(replacer)
    for (const live of [rows, count]) {
      const { context, createChannel } = refusingContext(true)
      expect(() => replacer.replace(live, context)).toThrow(
        expect.objectContaining({
          message: expect.stringMatching(/^Backend subscription closed/),
          cause: new Error('broker offline'),
        }),
      )
      expect(createChannel).not.toHaveBeenCalled()
    }
  })
})

describe('a `.live()` query whose `Live` a call drops', () => {
  it('leaves the router once collected, while another `Live` the call sent keeps its request open', async () => {
    const db = open('request')
    db.exec('create table n (id integer primary key)')
    const closing: (() => void)[] = []
    const request = { onClose: (callback: () => void) => closing.push(callback) }
    const kept = await requestStore.run({ [REQUEST_CONTEXT]: request }, async () => {
      await readT(db, 'n')
      return await readT(db)
    })
    let stale = 0
    kept.onStale(() => stale++)
    kept.send()
    await collectGarbage()
    expect(routed.size).toBe(1)
    db.prepare("update t set x = 'b' where id = 1").run()
    await settled()
    expect(stale).toBe(1)
    // The response ends once the client lets go of the `Live` it sent.
    for (const close of closing) close()
  })
})

describe('a `.live()` query waiting for its listener to be confirmed', () => {
  /** Reads `t` live in a call whose client can leave, counting the query's runs. */
  function readInCall(db: DatabaseSync) {
    const client = new AbortController()
    const request = { onClose() {}, abortSignal: client.signal }
    const call = { selects: 0, settled: false, abort: () => client.abort() }
    const reading = requestStore.run({ [REQUEST_CONTEXT]: request }, () => readT(db, 't', () => call.selects++))
    void reading.then(() => (call.settled = true))
    return Object.assign(call, { reading })
  }

  it("stops once its client leaves, and doesn't run again once the listener is confirmed", async () => {
    const { transport, gate } = gatedTransport()
    const call = readInCall(open('left', { transport }))
    await settled()
    expect([call.selects, call.settled]).toEqual([1, false])
    call.abort()
    await settled()
    expect([call.settled, routed.size, gate.unsubscribed]).toEqual([true, 0, 1])
    gate.open()
    await settled()
    expect(call.selects).toBe(1)
  })

  it('still runs again for another call waiting on the same listener', async () => {
    const { transport, gate } = gatedTransport()
    const db = open('stayed', { transport })
    const left = readInCall(db)
    const stayed = readInCall(db)
    await settled()
    left.abort()
    await settled()
    expect([left.settled, stayed.settled, gate.unsubscribed]).toEqual([true, false, 0])
    gate.open()
    const rows = await stayed.reading
    expect([rows.data, left.selects, stayed.selects]).toEqual([[{ id: 1, x: 'a' }], 1, 2])
  })
})

describe('a `.live()` query while the broker is away', () => {
  it('answers with its rows, and goes stale once the broker is back', async () => {
    const { transport, gate } = gatedTransport()
    const db = open('broker-away', { transport })
    const call = { [REQUEST_CONTEXT]: { onClose() {} } }
    const read = () => requestStore.run(call, () => readT(db))
    const rows = await read()
    expect(rows.data).toEqual([{ id: 1, x: 'a' }])
    let stale = 0
    rows.onStale(() => stale++)
    rows.send()
    // Known to be away, the broker is waited for no more.
    const start = performance.now()
    await read()
    expect(performance.now() - start).toBeLessThan(500)
    gate.open()
    await settled()
    expect(stale).toBe(1)
  })
})

describe('a `.live()` query whose client leaves while the broker opens its listeners', () => {
  it("lets go of the client's request, while the schema's listener never opens and another call still waits", async () => {
    let seq = 0
    const transport: BroadcastTransport = {
      listen: () => ({ opened: new Promise<void>(() => {}), unsubscribe() {} }),
      listenBinary: () => () => {},
      send: () => ({ seq: ++seq, timestamp: 0 }),
      sendBinary: () => ({ seq: ++seq, timestamp: 0 }),
    }
    const db = open('left-requests', { transport })
    const telefunctions = {
      rows: async () => {
        await Promise.resolve()
        return await readT(db)
      },
    }
    const requests: WeakRef<Request>[] = []
    // In a function of its own: the test's frame doesn't hold the request.
    const call = (client: AbortController) => {
      const request = new Request(`http://localhost/_telefunc?wire=${WIRE_VERSION}`, {
        method: 'POST',
        headers: { 'content-type': 'text/plain', 'x-telefunc-request': 'txt' },
        body: JSON.stringify({ name: 'rows', args: [] }),
        signal: client.signal,
      })
      requests.push(new WeakRef(request))
      return serve({ request, telefunctions })
    }
    const stayed = new AbortController()
    const waiting = call(stayed)
    // All calls share the first listener's deadline. Let the clients leave while it still waits.
    const leave = async () => {
      const client = new AbortController()
      const answered = call(client)
      await new Promise((resolve) => setTimeout(resolve, 12))
      client.abort()
      await answered
    }
    await Promise.all(Array.from({ length: 32 }, leave))
    await collectGarbage()
    expect(requests.slice(1).filter((request) => request.deref()).length).toBeLessThanOrEqual(1)
    stayed.abort()
    await waiting
  })
})

describe('a `.live()` query whose client leaves while the ORM still returns its result', () => {
  it("lets go of its tables once the call ends, not once it's collected", async () => {
    let unsubscribes = 0
    let seq = 0
    const transport: BroadcastTransport = {
      listen: () => () => void unsubscribes++,
      listenBinary: () => () => {},
      send: () => ({ seq: ++seq, timestamp: 0 }),
      sendBinary: () => ({ seq: ++seq, timestamp: 0 }),
    }
    const db = open('left-while-returning', { transport })
    // Held, as an app's cache would hold it: only the call ending can let go of its tables.
    const kept: unknown[] = []
    const ended = Promise.withResolvers<void>()
    const telefunctions = {
      rows: async () => {
        try {
          const rows = await readLive(async () => {
            const result = db.prepare('select * from t').all()
            await new Promise((resolve) => setTimeout(resolve, 30))
            return result
          }, 'liveDatabaseOfFile()')
          kept.push(rows)
          return rows.data
        } finally {
          ended.resolve()
        }
      },
    }
    const client = new AbortController()
    const request = new Request(`http://localhost/_telefunc?wire=${WIRE_VERSION}`, {
      method: 'POST',
      headers: { 'content-type': 'text/plain', 'x-telefunc-request': 'txt' },
      body: JSON.stringify({ name: 'rows', args: [] }),
      signal: client.signal,
    })
    const answered = serve({ request, telefunctions })
    await new Promise((resolve) => setTimeout(resolve, 10))
    client.abort()
    await answered
    await ended.promise
    expect([kept.length, unsubscribes]).toEqual([1, 1])
  })
})

/** Runs the garbage collector until the finalizers of what it collected ran (vitest runs with `--expose-gc`). */
async function collectGarbage(): Promise<void> {
  for (let i = 0; i < 8; i++) {
    assert(globalThis.gc)
    globalThis.gc()
    await new Promise((resolve) => setTimeout(resolve, 25))
  }
}
