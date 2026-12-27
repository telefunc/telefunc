import { Telefunc } from 'telefunc/cloudflare'

const telefunc = new Telefunc()

// Keeps the live connections, such as the clock's
export const TelefuncDurableObject = telefunc.TelefuncDurableObject

export default {
  async fetch(request: Request) {
    const response = await telefunc.serve({ request })
    return response ?? new Response('Not found', { status: 404 })
  },
}
