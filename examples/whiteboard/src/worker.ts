import { config } from 'telefunc'
import { Telefunc } from 'telefunc/cloudflare'

// A page draws 1 MB at once at most, see `limits.ts`
config.maxPayloadSize = '1m'

const telefunc = new Telefunc({
  context: (request) => ({ ip: request.headers.get('cf-connecting-ip') ?? 'local' }),
})

export const TelefuncDurableObject = telefunc.TelefuncDurableObject
export { BoardStorage } from './server/BoardStorage'

export default {
  async fetch(request: Request, env: Env) {
    const response = await telefunc.serve({ request, env })
    return response ?? new Response('Not found', { status: 404 })
  },
}
