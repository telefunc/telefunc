// A Worker that Wrangler bundles, without Vite, and without a binding for its Durable Object.
import { Channel, shield } from 'telefunc'
import { Telefunc } from 'telefunc/cloudflare'

const telefunctions = {
  onEcho: shield(shield.type.string, async (prefix) => {
    const channel = new Channel()
    channel.listen((message) => channel.send(prefix + message))
    return channel.client
  }),
}
const telefunc = new Telefunc({ telefunctions })

export const TelefuncDurableObject = telefunc.TelefuncDurableObject

export default {
  async fetch(request, env) {
    const response = await telefunc.serve({ request, env })
    return response ?? new Response('Not found', { status: 404 })
  },
}
