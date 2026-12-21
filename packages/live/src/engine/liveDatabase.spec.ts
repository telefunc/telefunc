// Two hosts of one database, as two session Durable Objects of one isolate are: each runs its calls with a channel mux
// of its own in context, as the Cloudflare adapter's session scope does. A `.live()` query on Deno, where telefunc's
// context is gone after the telefunction's first `await`. And a `.live()` query whose `Live` a call drops.

import { AsyncLocalStorage } from 'node:async_hooks'
import { mkdtempSync, rmSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { DatabaseSync } from 'node:sqlite'
// Installs telefunc's async context, which a host's calls run in.
import { config, REQUEST_CONTEXT, type BroadcastTransport, type ServerReplacerContext } from 'telefunc'
import { afterAll, describe, expect, it, vi } from 'vitest'
import type { Catalog } from '../core/catalog.js'
import { liveDatabaseOfFile } from '../drivers/nodeSqlite.js'
import { derived, type LiveCell } from '../live/live.js'
import { Router } from '../match/router.js'
import { EXTENSION_NAME } from '../wire/shared.js'
import { type Engine, LiveDatabase, type LiveOptions } from './liveDatabase.js'
import { readLive } from './liveQuery.js'

const store = ((globalThis as any)._telefunc['context/context.ts'].asyncStore ??= new AsyncLocalStorage())

function onHost<T>(id: string, call: () => T): T {
  return store.run({ [Symbol.for('telefunc.channelMux')]: { hostId: id, hostLocals: new Map() } }, call)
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
    const neverAnswered = () => new Promise<string>(() => {})
    void onHost('reset', () => live.ready({}, neverAnswered))
    await onHost('other', () => live.ready({}, async () => ''))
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

function readT(db: DatabaseSync, table = 't'): Promise<LiveCell<unknown[]>> {
  return readLive(async () => db.prepare(`select * from ${table}`).all(), 'liveDatabaseOfFile()') as Promise<
    LiveCell<unknown[]>
  >
}

describe('a `.live()` query on Deno, after an `await`', () => {
  /** Reads `t` live with no telefunc context, as a telefunction on Deno does after its first `await`, or as SSR does. */
  async function readOnDeno(db: DatabaseSync): Promise<LiveCell<unknown[]>> {
    const global = globalThis as { Deno?: unknown }
    global.Deno = {}
    try {
      return await readT(db)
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
    await new Promise((resolve) => setTimeout(resolve, 50))
    expect(stale()).toBe(1)
  })

  it("returns its snapshot when its tables can't be listened to, but sending it fails before a channel opens", async () => {
    let seq = 0
    const transport = {
      listen: () => ({ opened: Promise.reject(new Error('broker offline')), unsubscribe() {} }),
      listenBinary: () => () => {},
      send: () => ({ seq: ++seq, timestamp: 0 }),
      sendBinary: () => ({ seq: 0, timestamp: 0 }),
    } as unknown as BroadcastTransport
    const rows = await readOnDeno(open('offline', { transport }))
    const count = derived(() => rows.data.length) as LiveCell<number>
    expect([rows.data, count.data]).toEqual([[{ id: 1, x: 'a' }], 1])
    expect(routed.size).toBe(0)
    const [replacer] = config.extensions.find((extension) => extension.name === EXTENSION_NAME)!.responseTypes!
    for (const live of [rows, count]) {
      const createChannel = vi.fn()
      const context = { isRoot: true, createChannel } as unknown as ServerReplacerContext
      expect(() => replacer!.replace(live, context)).toThrow(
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
    const kept = await store.run({ [REQUEST_CONTEXT]: request }, async () => {
      await readT(db, 'n')
      return await readT(db)
    })
    let stale = 0
    kept.onStale(() => stale++)
    kept.send()
    await collectGarbage()
    expect(routed.size).toBe(1)
    db.prepare("update t set x = 'b' where id = 1").run()
    await new Promise((resolve) => setTimeout(resolve, 50))
    expect(stale).toBe(1)
    // The response ends once the client lets go of the `Live` it sent.
    for (const close of closing) close()
  })
})

/** Runs the garbage collector until the finalizers of what it collected ran (vitest runs with `--expose-gc`). */
async function collectGarbage(): Promise<void> {
  for (let i = 0; i < 8; i++) {
    ;(globalThis as unknown as { gc(): void }).gc()
    await new Promise((resolve) => setTimeout(resolve, 25))
  }
}
