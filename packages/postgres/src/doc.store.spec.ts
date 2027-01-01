import { docCases } from '../../redis/test/docCases.js'
import { atAnotherServer, rows, databases } from '../test/documents.js'

docCases(
  databases,
  async (store) => (await rows(store)).admin,
  atAnotherServer,
  (admin) => admin.pool.query('truncate telefunc.signs'),
)
