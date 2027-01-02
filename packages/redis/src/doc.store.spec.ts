import { afterAll, afterEach, describe, expect, it, vi } from 'vitest'
import { close } from 'telefunc/client'
import { docCases, OTHER_APP, openHere, storedText } from '../test/docCases.js'
import { atPage } from '../test/page.js'
import { atDocumentServer } from '../test/servers.js'
import { endReached, reached, runs, STORES } from '../test/stores.js'
import { RedisRoomDriver } from './RedisRoomDriver.js'

afterAll(() => endReached())
afterEach(() => vi.restoreAllMocks())
describe.runIf(runs)('Redis and Valkey', () => {
  docCases(STORES, reached, atDocumentServer, async (admin) => admin.del(await admin.keys('tf:0:{servers}:*')))

  for (const [i, store] of STORES.entries()) {
    it(`${store.name}: doc.leave() saves the edit even if the host stops and the last page leaves`, async () => {
      const admin = await reached(store)
      const id = `doc-leave-${i}`
      const host = atDocumentServer(
        String(admin.options.host),
        id,
        `${OTHER_APP}
await app.set('opened:' + id, '')
await holds('milk')
while (!(await app.exists('stop:' + id))) await sleep(10)`,
      )
      await vi.waitFor(async () => expect(await admin.exists(`opened:${id}`)).toBe(1), 10_000)
      const { doc, text } = await openHere(admin, id)
      const page = await atPage(doc)

      // The request to save reaches Redis after a fresh copy took over.
      const { readCells } = RedisRoomDriver.prototype
      vi.spyOn(RedisRoomDriver.prototype, 'readCells').mockImplementationOnce(async function (
        this: RedisRoomDriver,
        ...args
      ) {
        await close(page)
        await admin.set(`stop:${id}`, '')
        await host
        await openHere(admin, id)
        return readCells.call(this, ...args)
      })
      text.insert(0, 'milk')
      await doc.leave()
      expect(await storedText(admin, id)).toBe('milk')
    }, 60_000)
  }
})
