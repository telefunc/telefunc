import { config } from 'telefunc'
import { Telefunc } from 'telefunc/cloudflare'

declare global {
  namespace Telefunc {
    interface Context {
      /** Where a visitor comes from, to limit what one address may use. */
      address: string
    }
  }
}

/** The longest message, a piece of a line, is about 4 KB. */
config.maxPayloadSize = '64k'

const telefunc = new Telefunc({
  context(request) {
    const address = request.headers.get('cf-connecting-ip') ?? 'local'
    // One home or phone has a whole IPv6 network, which is the first half.
    return { address: address.split(':').slice(0, 4).join(':') }
  },
})

export const TelefuncDurableObject = telefunc.TelefuncDurableObject

export default {
  async fetch(request: Request, env: Env) {
    const response = await telefunc.serve({ request, env })
    return response ?? new Response('Not found', { status: 404 })
  },
}
