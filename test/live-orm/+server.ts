import type { Server as HttpServer } from 'node:http'
import { Hono } from 'hono'
import vike from '@vikejs/hono'
import { Telefunc } from 'telefunc/node'
import { Telefunc as TelefuncBun } from 'telefunc/bun'
import { runServerAction } from './server-actions'

// `pnpm preview:bun` serves the same build through Telefunc's Bun adapter.
const tfBun = 'Bun' in globalThis ? new TelefuncBun() : undefined
const tf = tfBun ? undefined : new Telefunc()
const app = new Hono()
vike(app)

app.all('/_telefunc', async (c) => (await tf!.serve({ request: c.req.raw })) ?? c.text('Not found', 404))

app.post('/api/server-action', (c) => {
  const key = c.req.query('key') ?? ''
  return runServerAction(key) ? c.json({ ok: true }) : c.json({ ok: false, reason: `no action ${key}` }, 404)
})

type BunRequest = Request & { runtime?: { bun?: { server: Parameters<TelefuncBun['serve']>[0]['server'] } } }

async function fetch(request: BunRequest): Promise<Response | undefined> {
  const server = request.runtime?.bun?.server
  if (tfBun && server) {
    const response = await tfBun.serve({ request, server })
    // Telefunc's own WebSocket handshake (`?_telefunc=ws`) is answered by Bun, once upgraded.
    const upgraded =
      request.headers.get('upgrade') === 'websocket' && new URL(request.url).searchParams.get('_telefunc') === 'ws'
    if (response || upgraded) return response
  }
  return app.fetch(request)
}

export default {
  fetch,
  prod: {
    port: 3000,
    ...(tfBun ? { bun: { websocket: tfBun.websocket } } : {}),
    onCreate(server: { node?: { server?: HttpServer } }) {
      tf?.installWebSocket(server)
    },
  },
}
