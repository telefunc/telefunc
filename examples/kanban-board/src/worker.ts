export { TelefuncDurableObject, worker as default }

import { provideTelefuncContext } from 'telefunc'
import { Telefunc } from 'telefunc/cloudflare'
import { telefunctions } from './telefunctions'

const telefunc = new Telefunc({ telefunctions })

class TelefuncDurableObject extends telefunc.TelefuncDurableObject {
  async fetch(request: Request) {
    // Telefunctions run here, in a session Durable Object: their getContext() is the context provided around them.
    const visitorKey = request.headers.get('cf-connecting-ip') ?? 'local'
    return provideTelefuncContext({ visitorKey }, () => super.fetch!(request))
  }
}

const worker = {
  async fetch(request: Request, env: Env) {
    return (await telefunc.serve({ request, env })) ?? env.ASSETS.fetch(request)
  },
}
