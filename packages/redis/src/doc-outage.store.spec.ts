import { afterAll, describe } from 'vitest'
import { docOutageCases } from '../test/docOutageCases.js'
import { atDocumentServer } from '../test/servers.js'
import { standaloneRows } from '../test/endpoints.js'
import { runs, STORES } from '../test/stores.js'

const rows = standaloneRows()
afterAll(() => rows.end())
describe.runIf(runs)('Redis and Valkey', () => {
  docOutageCases(STORES, rows.reached, atDocumentServer)
})
