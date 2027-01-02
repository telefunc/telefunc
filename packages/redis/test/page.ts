// A page, as the store specs run one: Telefunc's client calling a Telefunc server, both in this process.
export { atPage }

import { createClient } from 'telefunc/client'
import { Telefunc } from 'telefunc/node'
import '@telefunc/room/client'

/** `returned` as the page that called a telefunction returning it holds it. */
async function atPage<T>(returned: T): Promise<T> {
  const telefunctions = { onOpen: async () => returned }
  const telefunc = new Telefunc({ telefunctions })
  const { onOpen } = createClient<{ onOpen: () => Promise<T> }>({
    url: 'http://localhost/_telefunc',
    async fetch(url, init) {
      const response = await telefunc.serve({ request: new Request(url, init) })
      if (response === undefined) throw new Error(`the server has no answer for ${url}`)
      return response
    },
  })
  return await onOpen()
}
