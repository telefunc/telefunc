import { afterAll, describe } from 'vitest'
import { docCases } from '../test/docCases.js'
import { atDocumentServer } from '../test/servers.js'
import { endReached, reached, runs, STORES } from '../test/stores.js'

afterAll(() => endReached())
describe.runIf(runs)('Redis and Valkey', () => {
  docCases(STORES, reached, atDocumentServer, async (admin) => admin.del(await admin.keys('tf:0:{servers}:*')))
})
